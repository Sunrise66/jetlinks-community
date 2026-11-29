# Docker Compose 集群联调

这里提供两个对等 JetLinks 节点、一个 Nginx 入口、Redis 和 PostgreSQL/TimescaleDB。原单机部署可继续使用 [docker/run-all](../run-all/docker-compose.yml)。

## 启动

从仓库根目录执行，构建阶段使用 Java 17 和 Maven。镜像 Dockerfile 使用 JDK 21 基础镜像。

```bash
mvn -B -ntp -pl jetlinks-standalone -am -DskipTests package
docker build -t jetlinks-community:cluster-local jetlinks-standalone
cd docker/cluster
cp .env.example .env
# Edit .env and replace the CHANGE_ME_* values used by the selected profiles.
docker compose --env-file .env config --quiet
docker compose --env-file .env up -d
docker compose --env-file .env ps
docker compose --env-file .env exec -T nginx nginx -t
```

也可把 `.env` 的 `JETLINKS_IMAGE` 改为已发布的当前分支镜像。首次启动时 `ADMIN_USER_PASSWORD` 创建 admin 初始密码。复用数据库时，请使用该账户当前密码。

默认 HTTP/WS 入口为 `http://127.0.0.1:8848`，节点直连为 `http://127.0.0.1:18848` 和 `http://127.0.0.1:28848`。将设备网关配置为监听 `0.0.0.0:1883`（MQTT）或 `0.0.0.0:8800`（TCP）后，客户端可使用 Nginx 的同名端口。`network.resources` 声明可用端口范围，设备网关启用后才开始监听。

**每个节点必须独占一个 `/application/data` 挂载。** 节点分别使用 `./data/node-1`、`./data/node-2`、`./data/node-3`。PostgreSQL 和 Redis 仅通过 Compose 内部网络连接。应用镜像的入口已依赖 Bash，容器健康检查通过 Bash TCP 连接检查 HTTP readiness。Nginx 使用 Alpine 的 wget 探测代理端口，通过 Docker DNS 动态跟踪后端地址并对连接失败做被动摘流。[NGINX HTTP upstream](https://nginx.org/en/docs/http/ngx_http_upstream_module.html) · [NGINX stream upstream](https://nginx.org/en/docs/stream/ngx_stream_upstream_module.html)

## 可选 Profile

| Profile | 用法与入口 |
| --- | --- |
| `3nodes` | `docker compose --env-file .env --profile 3nodes up -d`。第三节点直连为 `http://127.0.0.1:38848`，Nginx 自动解析其地址。 |
| `s3` | `docker compose --env-file .env --profile s3 up -d`。MinIO API 为 `http://127.0.0.1:9000`，控制台为 `http://127.0.0.1:9001`。从容器访问使用 `http://minio:9000`。 |
| `mqtt-client` | `docker compose --env-file .env --profile mqtt-client up -d`。JetLinks 的 MQTT Client 连接 `emqx:1883`，宿主机发布测试消息可连接 `127.0.0.1:11883`。 |

`s3` Profile 默认使用公开的 MinIO 社区镜像源，供本地联调，生产请使用自行管理的 S3 服务或供应商提供的受支持镜像。[联调镜像](https://github.com/coollabsio/minio/pkgs/container/minio)

启用 MinIO Profile 后，默认 Provider 仍为 `local`。验证 S3 时，为 `JETLINKS_IMAGE` 安装并注册名为 `s3` 的 `FileServiceProvider`，按该实现配置端点、存储桶和 Secret，再在 `.env` 设 `FILE_MANAGER_STORAGE_TYPE=s3` 并重建应用容器。保留本地数据挂载。

## 验收

安装 Bash、curl、jq 和 Docker Compose v2。SHA-256 校验需要 `sha256sum` 或 macOS 自带的 `shasum`。在 `docker/cluster` 执行：

```bash
./verify-cluster.sh
./verify-cluster.sh --skip-failover
./verify-cluster.sh --env-file .env.example --skip-failover
```

脚本检查全部运行节点的原生 HTTP 200 readiness、管理员登录、唯一节点 ID、端口聚合，以及 node-1 到 node-2 的文件回读、SHA256 和双节点删除。缺省还会短暂停止 node-1，检查 Nginx 与其余节点能服务且成员列表收敛，然后恢复 node-1。仅想避免停机时使用 `--skip-failover`，文件验收仍会上传并清理脚本生成的小文件。脚本针对本目录的自有联调集群与默认 `local` 文件 Provider 运行。S3 接入后，请按所装 Provider 验证桶内对象。

可用环境变量：

| 变量 | 用途 |
| --- | --- |
| `JETLINKS_BASE_URL`、`JETLINKS_NODE_1_URL`、`JETLINKS_NODE_2_URL`、`JETLINKS_NODE_3_URL` | 覆盖 Nginx 或对应节点的 HTTP URL。未设置时按 Compose 发布端口推导，运行中的第三节点会自动加入检查。 |
| `JETLINKS_ADMIN_USERNAME`、`JETLINKS_ADMIN_PASSWORD` | 登录用户名默认 `admin`，密码默认取 Compose 中的 `ADMIN_USER_PASSWORD`。密码已轮换时用当前凭据覆盖。脚本登录适用于模板默认的无验证码、无加密登录。 |
| `JETLINKS_VERIFY_WAIT_SECONDS` | 每一步探针或收敛的最长等待时间，默认 180 秒。 |

更多生产部署、端口及回滚步骤见[集群部署与运维指南](../../docs/cluster-deployment.md)。
