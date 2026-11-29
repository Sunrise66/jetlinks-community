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

import io.netty.util.NetUtil;
import lombok.extern.slf4j.Slf4j;
import org.jetlinks.core.trace.TraceHolder;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.ConfigurableListableBeanFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.util.StringUtils;

import java.net.Inet4Address;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

@Slf4j
final class ClusterBootstrap implements BeanFactoryPostProcessor, DisposableBean {
    private final ConfigurableEnvironment environment;
    private DataDirectoryLock dataDirectoryLock;

    ClusterBootstrap(ConfigurableEnvironment environment) {
        this.environment = environment;
    }

    @Override
    public void postProcessBeanFactory(ConfigurableListableBeanFactory beanFactory) {
        registerEnvironmentAliases();
        ClusterProperties properties = Binder.get(environment)
            .bind("jetlinks.cluster", ClusterProperties.class)
            .orElseGet(ClusterProperties::new);
        Map<String, Object> resolved = new LinkedHashMap<>();

        if (properties.isEnabled()) {
            if (properties.getDataDirLock().isEnabled()) {
                dataDirectoryLock = DataDirectoryLock.acquire(Path.of("data"));
            }
            String host = properties.getExternalHost();
            String rpcHost = properties.getRpcExternalHost();
            if (needsHost(host)) {
                host = detectHost();
            }
            if (needsHost(rpcHost)) {
                rpcHost = host;
            }
            if (needsHost(host)) {
                log.warn("No non-loopback cluster address was found. Set jetlinks.cluster.external-host explicitly.");
            }
            if (!StringUtils.hasText(properties.getId()) || "default".equals(properties.getId())) {
                Integer externalPort = properties.getExternalPort();
                int gossipPort = externalPort != null && externalPort > 0 ? externalPort : properties.getPort();
                String id = deriveId(host, gossipPort);
                properties.setId(id);
                log.info("Derived cluster node ID [{}]", id);
            }

            resolved.put("jetlinks.cluster.id", properties.getId());
            resolved.put("jetlinks.cluster.external-host", host);
            resolved.put("jetlinks.cluster.rpc-external-host", rpcHost);
            resolved.put("jetlinks.cluster.resolved-server-id", properties.getId());
            if (!environment.containsProperty("jetlinks.server-id")) {
                resolved.put("jetlinks.server-id", properties.getId());
            }
            if (!environment.containsProperty("rule.engine.server-id")) {
                resolved.put("rule.engine.server-id", properties.getId());
            }
        } else {
            properties.setId("default");
            resolved.put("jetlinks.cluster.id", properties.getId());
        }
        environment.getPropertySources().addFirst(new MapPropertySource("jetlinksClusterIdentity", resolved));

        Cluster.setup(properties.getId(), properties.getName(), properties.getTags());
        Cluster.setup(environment);
        TraceHolder.setupGlobalName(properties.getId());
    }

    private void registerEnvironmentAliases() {
        Map<String, Object> aliases = new LinkedHashMap<>();
        String prefix = "jetlinks.cluster.";
        for (String key : List.of("external-host", "external-port", "rpc-port", "rpc-external-host",
            "rpc-external-port", "discovery.k8s-dns.service-name", "discovery.k8s-dns.port",
            "discovery.refresh-interval", "event-broker.type", "event-broker.buffer-size", "lock.lease-time", "lock.wait-timeout",
            "data-dir-lock.enabled", "startup-ddl-lock.enabled", "startup-ddl-lock.wait-timeout",
            "startup-ddl-lock.lease-time", "session.offline-compensation.enabled", "session.offline-compensation.grace-period",
            "session.offline-compensation.scan-batch-size")) {
            String value = environment.getProperty(prefix + key);
            if (value != null) {
                aliases.put(prefix + key, value);
            }
        }
        for (String key : List.of("jetlinks.network.mqtt-client.cluster-client-id-suffix-enabled",
            "jetlinks.network.mqtt-client.cluster-shared-subscription-enabled",
            "jetlinks.network.mqtt-client.cluster-shared-group", "file.manager.storage-type",
            "file.manager.local.rpc-cache-to-local")) {
            String value = environment.getProperty(key);
            if (value != null) {
                aliases.put(key, value);
            }
        }
        String envPrefix = "JETLINKS_CLUSTER_RULE_ENGINE_SCHEDULER_TAGS_";
        for (var source : environment.getPropertySources()) {
            if (source instanceof SystemEnvironmentPropertySource system) {
                for (String envKey : system.getPropertyNames()) {
                    if (envKey.startsWith(envPrefix) && envKey.length() > envPrefix.length()) {
                        String tag = envKey.substring(envPrefix.length()).toLowerCase(Locale.ROOT);
                        String key = prefix + "rule-engine.scheduler-tags." + tag;
                        aliases.putIfAbsent(key, environment.getProperty(key));
                    }
                }
            }
        }
        if (!aliases.isEmpty()) {
            environment.getPropertySources().addFirst(new MapPropertySource("jetlinksClusterEnvironmentAliases", aliases));
        }
    }

    private String deriveId(String host, int port) {
        String podName = environment.getProperty("POD_NAME", "").trim();
        if (StringUtils.hasText(podName)) {
            return podName;
        }

        String hostname = environment.getProperty("HOSTNAME", "").trim();
        String identityHost = hostname;
        if (needsHost(identityHost)) {
            identityHost = NetUtil.isValidIpV4Address(host) || NetUtil.isValidIpV6Address(host)
                ? host : detectHost();
        }
        if (!needsHost(identityHost) && port > 0) {
            return identityHost + ":" + port;
        }

        String prefix = needsHost(identityHost) ? "node" : identityHost;
        String id = prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
        log.warn("Node ID [{}] will change on restart. Set jetlinks.cluster.id or a fixed Gossip port.", id);
        return id;
    }

    private String detectHost() {
        String podIp = environment.getProperty("POD_IP");
        if (!needsHost(podIp)) {
            return podIp;
        }
        try {
            for (NetworkInterface network : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                String name = network.getName();
                if (!network.isUp() || network.isLoopback() || network.isVirtual()
                    || name.startsWith("docker") || name.startsWith("veth") || name.startsWith("br-")) {
                    continue;
                }
                for (var address : Collections.list(network.getInetAddresses())) {
                    if (address instanceof Inet4Address && !address.isLoopbackAddress() && !address.isLinkLocalAddress()) {
                        return address.getHostAddress();
                    }
                }
            }
        } catch (SocketException e) {
            log.warn("Cannot enumerate cluster network interfaces", e);
        }
        return "127.0.0.1";
    }

    private static boolean needsHost(String host) {
        return !StringUtils.hasText(host) || host.startsWith("127.")
            || "localhost".equalsIgnoreCase(host) || "::1".equals(host);
    }

    @Override
    public void destroy() throws Exception {
        if (dataDirectoryLock != null) {
            dataDirectoryLock.close();
        }
    }
}
