# JetLinks Community 集群部署与运维

## 路线 A 拓扑

```mermaid
flowchart LR
  UI[HTTP 和 WebSocket 客户端] --> LB[负载均衡]
  Device[MQTT 和 TCP 设备] --> LB
  LB --> A[JetLinks 节点 A]
  LB --> B[JetLinks 节点 B]
  A <-->|ScaleCube Gossip 和 RSocket| B
  A --> PG[(PostgreSQL / TimescaleDB)]
  B --> PG
  A --> Redis[(Redis)]
  B --> Redis
  A --> VA[(A 的独立 data 卷)]
  B --> VB[(B 的独立 data 卷)]
```

所有节点运行同一镜像和业务角色，共用数据库与 Redis。ScaleCube 发现成员并交换集群事件，RSocket 承载跨节点 RPC。文件、会话 MVStore 和磁盘缓冲按节点隔离。**每个节点使用独立目录、独立 RWO PVC 或独立 EmptyDir。禁止同时挂载同一个 `/application/data` 或 RWX 卷。**

- 路线 B 可通过 `EventBrokerProvider` SPI 接入外部消息队列，或让平台 MQTT Client 接入 EMQX。Compose 的 EMQX Profile 用于联调，路线 A 的默认依赖仍为 Redis 和 PostgreSQL/TimescaleDB。
- 路线 C 可通过 `Cluster.tags()`、`DeviceGatewayRoleFilter`、规则调度标签和 `shareCluster=false` 的网络配置逐步划分网关池与业务池。默认网关筛选器允许所有节点，生产分池时需要相应的筛选实现与配置。

### 端口与网络边界

| 端口 | 用途 | 放行范围 |
| --- | --- | --- |
| TCP 8848 | 平台 HTTP/WS、Actuator、登录和业务 API | 负载均衡、Ingress、运维探针到应用。生产外部 HTTP/WS 通过 TLS 443。 |
| TCP 1883 | MQTT Server 设备接入 | 设备网段到四层负载均衡，再到启用 MQTT 网关的节点。 |
| TCP 8800 | TCP Server 设备接入 | 设备网段到四层负载均衡，再到启用 TCP 网关的节点。 |
| TCP 7001 | ScaleCube Gossip 和 DNS 种子地址 | JetLinks 节点双向互通。 |
| TCP 7002 | RSocket 节点 RPC | JetLinks 节点双向互通。 |
| TCP 5432 | PostgreSQL/TimescaleDB | 应用到数据库。 |
| TCP 6379 | Redis 默认端口 | 应用到 Redis。Sentinel 或 Cluster 同时按实际访问拓扑放行。 |
| TCP 9000/9001 | 可选 MinIO API 和管理控制台 | API 向使用 S3 Provider 的应用开放，控制台仅供运维。 |
| TCP 11883 | Compose 可选 EMQX 的宿主机映射 | 仅本地联调。Compose 内部用 `emqx:1883`。 |

K8s 还需允许 Pod 访问集群 DNS。MQTT/TCP 的监听器在设备网关配置生效后开放。Compose Nginx 使用 HTTP/stream 的被动失败检测与 Docker DNS，启动时由容器就绪检查等待基础节点。设备长连接掉线后需由客户端重连。 [NGINX HTTP upstream](https://nginx.org/en/docs/http/ngx_http_upstream_module.html) · [NGINX stream upstream](https://nginx.org/en/docs/stream/ngx_stream_upstream_module.html)

## 单机与集群配置

默认单机运行保留 `Cluster.id()=default`、`./data/sessions/default`、本地 EventBus 与锁、原样 MQTT Client 参数。单机实例可继续用 [原单机 Compose](../docker/run-all/docker-compose.yml)。以下默认值取自 `ClusterProperties`、`ClusterBootstrap`、`MqttClientProvider`、`FileProperties` 和 standalone 的 `application.yml`。环境变量列包含应用显式兼容的别名。

| 配置键 | 环境变量 | 单机默认或行为 | 集群默认或行为 |
| --- | --- | --- | --- |
| `jetlinks.cluster.enabled` | `JETLINKS_CLUSTER_ENABLED` | `false` | 设置 `true` 开启集群。 |
| `jetlinks.cluster.id` | `JETLINKS_CLUSTER_ID` | 固定 `default` | 可显式配置稳定 ID。未设或为 `default` 时先用 `POD_NAME`，再尝试主机名或非回环 IP 配固定 Gossip 端口，动态端口时追加随机后缀。 |
| `jetlinks.cluster.name` | `JETLINKS_CLUSTER_NAME` | `default` | 默认 `default`，同一集群使用同名，隔离集群使用独立命名空间。 |
| `jetlinks.cluster.tags` | `JETLINKS_CLUSTER_TAGS_ROLE` 等 | 用户标签默认空 | 用于节点元数据和角色筛选，默认用户标签为空。 |
| `jetlinks.cluster.port` | `JETLINKS_CLUSTER_PORT` | `0`，动态 | 默认 `0`，模板固定 `7001`。 |
| `jetlinks.cluster.external-host` | `JETLINKS_CLUSTER_EXTERNAL_HOST` | `127.0.0.1` | 未指定有效地址时探测非回环地址。 |
| `jetlinks.cluster.external-port` | `JETLINKS_CLUSTER_EXTERNAL_PORT` | 未设，跟随监听 | 未设，跟随 Gossip 监听端口。 |
| `jetlinks.cluster.rpc-port` | `JETLINKS_CLUSTER_RPC_PORT` | `0`，动态 | 默认 `0`，模板固定 `7002`。 |
| `jetlinks.cluster.rpc-external-host` | `JETLINKS_CLUSTER_RPC_EXTERNAL_HOST` | `127.0.0.1` | 未指定有效地址时跟随集群公布地址。 |
| `jetlinks.cluster.rpc-external-port` | `JETLINKS_CLUSTER_RPC_EXTERNAL_PORT` | 未设，跟随监听 | 未设，跟随 RPC 监听端口。 |
| `jetlinks.cluster.seeds` | `JETLINKS_CLUSTER_SEEDS` | 空列表 | 空列表，`static` 或 `composite` 可提供逗号分隔的 `host:port`。 |
| `jetlinks.cluster.discovery.type` | `JETLINKS_CLUSTER_DISCOVERY_TYPE` | `static`，动态发现关闭 | `composite`。可选 `static`、`redis`、`k8s-dns` 或 `composite`。 |
| `jetlinks.cluster.discovery.redis.ttl` | `JETLINKS_CLUSTER_DISCOVERY_REDIS_TTL` | 不启用 | `30s`，按 TTL 的三分之一续约。 |
| `jetlinks.cluster.discovery.k8s-dns.service-name` | `JETLINKS_CLUSTER_DISCOVERY_K8S_DNS_SERVICE_NAME` | 不启用 | 空，K8s 模板传入 Headless Service FQDN。 |
| `jetlinks.cluster.discovery.k8s-dns.port` | `JETLINKS_CLUSTER_DISCOVERY_K8S_DNS_PORT` | 不启用 | `0` 回退 Gossip 监听端口，DNS 发现要求有效固定端口。 |
| `jetlinks.cluster.discovery.refresh-interval` | `JETLINKS_CLUSTER_DISCOVERY_REFRESH_INTERVAL` | 不启动对账 | `30s`。 |
| `jetlinks.cluster.event-broker.type` | `JETLINKS_CLUSTER_EVENT_BROKER_TYPE` | 强制 `none` | `scalecube`，可设 `redis` 或 `none`，也可用注册的 SPI。 |
| `jetlinks.cluster.event-broker.buffer-size` | `JETLINKS_CLUSTER_EVENT_BROKER_BUFFER_SIZE` | 无远程队列 | `4096`，用于远程发件缓冲。 |
| `jetlinks.cluster.lock.type` | `JETLINKS_CLUSTER_LOCK_TYPE` | `local` | `redis`，可降级为 `local`。 |
| `jetlinks.cluster.lock.lease-time` | `JETLINKS_CLUSTER_LOCK_LEASE_TIME` | 不启用 | `30s`。 |
| `jetlinks.cluster.lock.wait-timeout` | `JETLINKS_CLUSTER_LOCK_WAIT_TIMEOUT` | 不启用 | `10s`。 |
| `jetlinks.cluster.data-dir-lock.enabled` | `JETLINKS_CLUSTER_DATA_DIR_LOCK_ENABLED` | 不加锁 | `true`，锁定 `./data/.cluster-node.lock`。 |
| `jetlinks.cluster.rule-engine.scheduler-tags` | `JETLINKS_CLUSTER_RULE_ENGINE_SCHEDULER_TAGS_*` | 不启用集群筛选 | 默认空，按标签限制可选调度节点。 |
| `jetlinks.cluster.startup-ddl-lock.enabled` | `JETLINKS_CLUSTER_STARTUP_DDL_LOCK_ENABLED` | 不启用 | `true`，保护建表和初始用户写入。 |
| `jetlinks.cluster.startup-ddl-lock.wait-timeout` | `JETLINKS_CLUSTER_STARTUP_DDL_LOCK_WAIT_TIMEOUT` | 不启用 | `120s`。 |
| `jetlinks.cluster.startup-ddl-lock.lease-time` | `JETLINKS_CLUSTER_STARTUP_DDL_LOCK_LEASE_TIME` | 不启用 | `180s`。 |
| `jetlinks.cluster.session.offline-compensation.enabled` | `JETLINKS_CLUSTER_SESSION_OFFLINE_COMPENSATION_ENABLED` | 不启用 | `true`。 |
| `jetlinks.cluster.session.offline-compensation.grace-period` | `JETLINKS_CLUSTER_SESSION_OFFLINE_COMPENSATION_GRACE_PERIOD` | 不启用 | `60s`。 |
| `jetlinks.cluster.session.offline-compensation.scan-batch-size` | `JETLINKS_CLUSTER_SESSION_OFFLINE_COMPENSATION_SCAN_BATCH_SIZE` | 不启用 | `200`。 |
| `jetlinks.network.mqtt-client.cluster-client-id-suffix-enabled` | `JETLINKS_NETWORK_MQTT_CLIENT_CLUSTER_CLIENT_ID_SUFFIX_ENABLED` | 原样使用 clientId | `true`，追加节点后缀或按 `${cluster.id}` 占位符生成 ID。 |
| `jetlinks.network.mqtt-client.cluster-shared-subscription-enabled` | `JETLINKS_NETWORK_MQTT_CLIENT_CLUSTER_SHARED_SUBSCRIPTION_ENABLED` | 原样使用订阅配置 | `true`。手写 `$share/` 和 `$queue/` 前缀继续使用。 |
| `jetlinks.network.mqtt-client.cluster-shared-group` | `JETLINKS_NETWORK_MQTT_CLIENT_CLUSTER_SHARED_GROUP` | 不启用 | 默认 `jetlinks-<集群名>`。组名须非空并避开 `/`、`+` 和 `#`。 |
| `file.manager.storage-type` | `FILE_MANAGER_STORAGE_TYPE` | 默认 `local`，兼容旧 `default-service` | 默认 `local`，支持跨节点读删与分片转发，或切换已注册 Provider。 |
| `file.manager.local.rpc-cache-to-local` | `FILE_MANAGER_LOCAL_RPC_CACHE_TO_LOCAL` | 不启用 | `false`，开启后可落盘缓存完整回读文件。 |
| `file.manager.sharding-timeout` | `FILE_MANAGER_SHARDINGTIMEOUT` | `10m` | `10m`，也用于跨节点分片 RPC 超时。 |
| `server.shutdown` | `SERVER_SHUTDOWN` | `graceful` | `graceful`。 |
| `spring.lifecycle.timeout-per-shutdown-phase` | `SPRING_LIFECYCLE_TIMEOUTPERSHUTDOWNPHASE` | `30s` | `30s`。 |
| `management.endpoint.health.probes.enabled` | `MANAGEMENT_ENDPOINT_HEALTH_PROBES_ENABLED` | `true` | `true`。 |

集群模式默认对齐设备服务与规则调度的节点 ID。检查显式设置的 `jetlinks.server-id` 或 `rule.engine.server-id`，避免复用同一值。探针为 `/actuator/health/liveness` 和 `/actuator/health/readiness`，免登录，返回原生 JSON。Readiness 联检 R2DBC、Redis 和集群/RPC 启动状态，摘流或故障时返回 503。

MQTT 区分空主题层级。自动共享订阅会把 `/device/+/up` 发为 `$share/<组>//device/+/up`，把 `device/+/up` 发为 `$share/<组>/device/+/up`。接收侧只剥离共享前缀，业务仍看到对应的原始主题层级。 [MQTT 5.0 $4.7 与 $4.8.2](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)

## Docker Compose 本地联调

按 [Compose 联调指南](../docker/cluster/README.md) 构建当前源码镜像、复制 `.env.example` 并替换占位密码。可叠加 `3nodes`、`s3`、`mqtt-client`。发布端口只绑定回环地址是本地模板默认值。修改 `HTTP_PORT` 时，Compose 同时更新应用生成的外部文件 URL 端口。

```bash
cd docker/cluster
docker compose --env-file .env up -d
./verify-cluster.sh --skip-failover
./verify-cluster.sh
```

脚本登录后从 node-1 上传，从 node-2 直连读取并比对 SHA256，再从 node-2 调用 `DELETE /file/{id}`。该接口要求登录并持有 `file-manager` 的 `delete` 权限，成功返回 204，文件不存在返回 404，非法 ID 返回 400。脚本检查两节点的物理文件和读接口，再执行可选停机演练并恢复 node-1。

## Kubernetes 生产部署

1. 准备 PostgreSQL/TimescaleDB、Redis 和可读写的存储类。多个 Pod 的 `DB_*`、`REDIS_*`、集群名和镜像应一致。将 namespace、内部服务域名、镜像仓库、域名及 TLS Secret 改为环境实际值。若集群域名不同，更新 `JETLINKS_CLUSTER_DISCOVERY_K8S_DNS_SERVICE_NAME`。`SPRING_APPLICATION_JSON` 中的 `api.base-path` 用于生成外部文件 URL。
2. 创建目标 Namespace，再使用 ExternalSecret、SealedSecret 或独立授权的安全清单创建 `jetlinks-secrets`。使用 [Secret 模板](../deploy/k8s/base/secret.yaml.example) 核对字段，凭据放在版本控制之外。若使用私有镜像仓库，需要为 Pod 提供镜像拉取凭据。配置 HTTPS 时同时准备 `jetlinks-tls`。
3. 选择 StatefulSet 或 Deployment，并选择一种清单渲染。Ingress 示例使用 F5 NGINX Ingress Controller 的 WebSocket 与 timeout 注解。按集群实际的 IngressClass 和控制器调整。MQTT/TCP 使用 ClusterIP 后的四层负载均衡或按环境改成 LoadBalancer。 [F5 NGINX Ingress 注解参考](https://docs.nginx.com/nginx-ingress-controller/configuration/ingress-resources/advanced-configuration-with-annotations/)
4. 用下面命令部署选定目录。确保当前 kubectl context 指向目标集群。

```bash
kubectl apply -f deploy/k8s/base/namespace.yaml
kubectl kustomize deploy/k8s/base
kubectl kustomize deploy/k8s/overlays/stateless-deployment
kubectl kustomize deploy/k8s/overlays/s3-storage

# Example after provisioning jetlinks-secrets and updating the image and endpoints.
kubectl apply -k deploy/k8s/base
kubectl -n jetlinks rollout status statefulset/jetlinks
kubectl -n jetlinks get pods,pvc,pdb
kubectl -n jetlinks get endpointslices -l kubernetes.io/service-name=jetlinks-headless
```

| 变体 | 适用场景 |
| --- | --- |
| `deploy/k8s/base` | 默认 StatefulSet。Pod 名作为稳定节点 ID，每个 Pod 使用独立 RWO PVC，适合保留会话、缓冲和本地文件。 |
| `overlays/stateless-deployment` | Deployment 与独立 EmptyDir。Pod 替换会清空对应本地数据，适用于会话可重建、文件已外置或可再生的负载。该层渲染会移除 StatefulSet。 |
| `overlays/s3-storage` | StatefulSet + `FILE_MANAGER_STORAGE_TYPE=s3`。需要镜像预装实现。各节点仍保有独立 PVC，保存会话及缓冲。 |

从已有 StatefulSet 切换到 Deployment 或反向切换时，先摘流并缩容旧工作负载，再明确移除旧控制器，随后部署新变体。普通 `kubectl apply -k` 会保留之前创建的另一种控制器。提前备份并迁移需要保留的文件和会话数据。

Downward API 注入 Pod 名和 IP。两个传输端口通过 Headless Service 和 `publishNotReadyAddresses: true` 提供成员地址。普通 Service 按就绪状态发布流量端点。Startup Probe 提供约 5 分钟冷启动窗口，liveness/readiness 使用独立端点。Pod 删除时先运行 `preStop` 的 5 秒摘流缓冲，再由 JVM 在 45 秒总宽限期内处理 HTTP、缓存与退群。PDB 保留至少一个可用 Pod，保护自愿驱逐。 [Kubernetes Downward API](https://kubernetes.io/docs/concepts/workloads/pods/downward-api/) · [Kubernetes PDB](https://kubernetes.io/docs/tasks/run-application/configure-pdb/)

### S3/MinIO

应用负责按 `file.manager.storage-type` 选择已注册的 `FileServiceProvider`。S3/MinIO 实现须由镜像扩展注册，例如注册名 `s3`。按实现文档注入端点、区域、桶和凭据，Secret 模板中的 S3 字段为适配示例。先验证新文件的上传、回读与删除。存量文件元数据保留原 Provider，需保留源卷和读取能力，按业务计划复制并迁移元数据后再释放源卷。

### Redis 拓扑

- **单实例**。Compose 模板使用 `REDIS_HOST`、`REDIS_PORT`、`REDIS_DATABASE`、`REDIS_PASSWORD`，与应用 YAML 占位符一致。
- **Sentinel**。按 Spring Boot 的 `spring.data.redis.sentinel.master` 和 `spring.data.redis.sentinel.nodes` 配置发现入口，环境变量为 `SPRING_DATA_REDIS_SENTINEL_MASTER`、`SPRING_DATA_REDIS_SENTINEL_NODES`。Redis 数据节点与 Sentinel 的认证分别按实际拓扑配置。
- **Cluster**。以 `spring.data.redis.cluster.nodes`（`SPRING_DATA_REDIS_CLUSTER_NODES`）配置节点列表，使用 DB 0，并确保所有宣告的槽位节点可达。集群发现、分布式锁和分片归属/进度等实现使用带 `{clusterName}` 的键，相关 Lua 在单键上执行。Hash Tag 约束槽位，延迟和分片负载需要结合业务流量评估。

单实例是 Compose 联调拓扑。Sentinel 切主、Redis Cluster 重分片，以及 Redis EventBroker 在具体拓扑上的订阅恢复需要依照目标环境做专项验收。 [Spring Boot Redis 属性](https://docs.spring.io/spring-boot/3.4/appendix/application-properties/index.html#appendix.application-properties.data.spring.data.redis.cluster.nodes) · [Redis Cluster Hash Tags](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags)

## 存量单机升级

1. 记录镜像、数据库版本、Redis 连接、网络配置和对外入口。停写并备份数据库、Redis 以及完整 `./data`，然后优雅停止单机。
2. 为已在单机上的节点选定稳定集群 ID，例如 `node-1`。在该节点专属卷中备份 `./data/sessions/default`，在停机状态下复制到 `./data/sessions/node-1`。使用实际 `Cluster.safeId()` 作为目录名，保留所有者与权限。协议 JAR、插件 JAR 和本地文件继续位于该节点的专属卷。其他节点从独立空卷启动。无法恢复的连接由设备重连重建。
3. 核查每个网络组件的 `shareCluster`。`null/true` 表示共享配置。为 `false` 的项目提供精确节点 ID 项，或者匹配目标节点标签的配置项。核查遗漏节点的网关是否应该停用，以及固定监听端口与服务入口是否一致。
4. 确认数据库已创建、账号能执行建表与初始化。若应用账号无权安装 TimescaleDB 扩展，先在目标库由数据库管理员启用该扩展。空库首次部署建议先让首节点 Ready，再扩到多节点。并发启动时保持 Redis 启动 DDL 锁启用，其他节点等待首节点完成 DDL 和初始用户写入。
5. 启用集群并先启动持有原数据的节点，检查 readiness、会话恢复和文件读取。再启动其余节点，校验成员、端口、协议、插件以及设备上报后切回流量。

## 滚动升级和扩缩容

- 部署前记录可用回滚镜像并确认备份可读。每次逐个摘流升级，等待该节点 readiness、成员视图、设备网关和端口稳定后再处理下一节点。跨节点分片收发双方应使用兼容的 RPC 编码版本。
- 扩容时分配独立卷，检查新 ID、DNS 发现、`shareCluster` 条目以及角色标签。缩容前将该节点持有的本地文件迁移到保留节点或持久化 Provider，并验证可读。保留缩容节点的原卷直至完成数据核对。
- 配置变更需要重建容器或滚动重启。调整 ConfigMap 后，使用 `kubectl -n jetlinks rollout restart statefulset/jetlinks`，或针对 Deployment 使用同名命令。Compose 修改 `.env` 后，使用相同 Profile 重新运行 `docker compose up -d`。
- 优雅摘流按节点确认平台 HTTP、设备连接、磁盘缓冲和成员列表。PDB 约束自愿驱逐，容量规划应为剩余节点预留持有流量的余量。

### 故障定位

| 现象 | 检查 |
| --- | --- |
| Readiness 503 | 检查 R2DBC、Redis、ScaleCube/RPC 启动和摘流状态。空库并发启动时查看 DDL 锁等待、租约和数据库权限。 |
| 节点列表缺失或分裂 | 核对 ID、集群名、Headless EndpointSlice、DNS、公告地址和双向 7001/7002 连通；核对子网防火墙。 |
| MQTT 重复或互踢 | 检查客户端 ID、共享组及 broker 对共享订阅的支持。保留前导斜杠对应的空主题层级，确保同组节点订阅同一过滤器。 |
| 端口不可用 | 检查 `/network/resources/alive/_current` 与 `/_all`，核对设备网关启用、监听地址、`shareCluster` 及 1883/8800 四层转发。 |
| 文件在另一节点无法读取 | 检查源节点在线、独立卷、RPC 7002、存储 Provider 与元数据。源节点离线时依赖可用副本或外置存储。 |
| 数据目录加锁失败 | 检查多实例是否打开同一目录。停止冲突实例，为每节点单独挂载后再启动。 |
| Nginx 502 或 WebSocket 提前断开 | 检查后端 readiness、Docker DNS 解析、Upgrade/Connection 头和代理超时。执行 `docker compose exec -T nginx nginx -t` 检查加载的配置。 |

### 配置降级与回滚至单机

1. **收敛流量**。故障时先将入口指向一个稳定节点，让其他节点停止接新流量。可快速保存配置降级值，实际生效时间取决于重启与探针。按故障原因选择 `JETLINKS_CLUSTER_EVENT_BROKER_TYPE=redis` 切换跨节点事件传输，或在单节点承载流量后使用 `JETLINKS_CLUSTER_EVENT_BROKER_TYPE=none`、`JETLINKS_CLUSTER_LOCK_TYPE=local`。多节点共享写入时保留分布式锁与事件同步。
2. **保留数据**。停止其他节点，核对文件副本、缓冲与会话。跨节点复制完文件后抽样校验哈希。将要保留的会话目录备份并停机复制回 `./data/sessions/default`。保留原集群卷以便复盘或恢复。
3. **重启单机**。设置 `JETLINKS_CLUSTER_ENABLED=false`，将应在单机工作的 `shareCluster=false` 网络组件调整为共享配置或显式补齐 `default` 节点项。使用选定的本地卷和已验证可用的数据库/Redis 启动单机，待探针和报文收发通过后恢复入口流量。
4. **需要回退镜像时**。使用与当前数据结构兼容的镜像和备份。数据库结构已变更时先核对兼容性，再按恢复计划使用迁移前备份。
