/*
 * Copyright 2025 JetLinks https://www.jetlinks.cn
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.jetlinks.community.configure.cluster;

import lombok.Getter;
import lombok.Setter;
import org.jetlinks.community.configure.cluster.event.ClusterEventBus;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

@ConfigurationProperties(prefix = "jetlinks.cluster")
@Getter
@Setter
public class ClusterProperties {

    private boolean enabled;

    private String id = "default";

    private String name = "default";

    //集群节点对外暴露的host
    private String externalHost = "127.0.0.1";

    //集群节点对外暴露的端口
    private Integer externalPort;

    //集群本地监听端口
    private int port;

    //集群rpc对外暴露的host
    private String rpcExternalHost = "127.0.0.1";

    //集群rpc对外暴露的端口
    private Integer rpcExternalPort;

    //集群rpc调用端口
    private int rpcPort;

    private List<String> seeds = new ArrayList<>();


    private Map<String, String> tags = new LinkedHashMap<>();
    private final Discovery discovery = new Discovery();
    private final EventBroker eventBroker = new EventBroker();
    private final Lock lock = new Lock();
    private final DataDirLock dataDirLock = new DataDirLock();
    private final RuleEngine ruleEngine = new RuleEngine();
    private final StartupDdlLock startupDdlLock = new StartupDdlLock();
    private final Session session = new Session();

    @Getter
    @Setter
    public static class StartupDdlLock {
        private boolean enabled = true;
        private Duration waitTimeout = Duration.ofSeconds(120);
        private Duration leaseTime = Duration.ofSeconds(180);
    }

    @Getter
    public static class Session {
        private final OfflineCompensation offlineCompensation = new OfflineCompensation();
    }

    @Getter
    @Setter
    public static class OfflineCompensation {
        private boolean enabled = true;
        private Duration gracePeriod = Duration.ofSeconds(60);
        private int scanBatchSize = 200;
    }

    @Getter
    @Setter
    public static class Discovery {
        private String type;
        private Duration refreshInterval = Duration.ofSeconds(30);
        private final Redis redis = new Redis();
        private final K8sDns k8sDns = new K8sDns();

        @Getter
        @Setter
        public static class Redis {
            private Duration ttl = Duration.ofSeconds(30);
        }

        @Getter
        @Setter
        public static class K8sDns {
            private String serviceName = "";
            private int port;
        }
    }

    @Getter
    @Setter
    public static class EventBroker {
        private String type;
        private int bufferSize = ClusterEventBus.DEFAULT_BUFFER_SIZE;
    }

    @Getter
    @Setter
    public static class Lock {
        private String type;
        private Duration leaseTime = Duration.ofSeconds(30);
        private Duration waitTimeout = Duration.ofSeconds(10);
    }

    @Getter
    @Setter
    public static class DataDirLock {
        private boolean enabled = true;
    }

    @Getter
    @Setter
    public static class RuleEngine {
        private Map<String, String> schedulerTags = new LinkedHashMap<>();
    }

    public String discoveryType() {
        return enabled ? Objects.requireNonNullElse(discovery.type, "composite") : "static";
    }

    public String eventBrokerType() {
        return enabled ? Objects.requireNonNullElse(eventBroker.type, "scalecube") : "none";
    }

    public String lockType() {
        return enabled ? Objects.requireNonNullElse(lock.type, "redis") : "local";
    }

    public static String globalName() {
        return Cluster.name();
    }
}
