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

import io.scalecube.cluster.ClusterConfig;
import io.scalecube.cluster.transport.api.MessageCodec;
import io.scalecube.cluster.transport.api.Transport;
import io.scalecube.net.Address;
import io.scalecube.services.transport.rsocket.RSocketClientTransportFactory;
import io.scalecube.services.transport.rsocket.RSocketServerTransportFactory;
import io.scalecube.services.transport.rsocket.RSocketServiceTransport;
import io.scalecube.transport.netty.tcp.TcpTransportFactory;
import org.jetlinks.community.configure.cluster.discovery.ConfiguredSeedDiscovery;
import org.jetlinks.community.configure.cluster.discovery.SeedReconciliation;
import org.jetlinks.community.configure.cluster.event.ClusterEventBroker;
import org.jetlinks.community.configure.cluster.event.ClusterEventBus;
import org.jetlinks.community.configure.cluster.event.EventBrokerContext;
import org.jetlinks.community.configure.cluster.event.EventBrokerProvider;
import org.jetlinks.community.configure.cluster.event.RedisEventBroker;
import org.jetlinks.community.configure.cluster.event.ScalecubeEventBroker;
import org.jetlinks.community.configure.cluster.lock.RedisClusterReactiveLockManager;
import org.jetlinks.community.lock.ClusterTaskClaims;
import org.jetlinks.community.lock.ReactiveLockHolder;
import org.jetlinks.core.cluster.ClusterManager;
import org.jetlinks.core.cluster.ServerNode;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.supports.cluster.redis.RedisClusterManager;
import org.jetlinks.supports.config.EventBusStorageManager;
import org.jetlinks.supports.event.InternalEventBus;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import org.jetlinks.supports.scalecube.ExtendedClusterImpl;
import org.jetlinks.supports.scalecube.rpc.ScalecubeRpcManager;
import org.nustaq.serialization.FSTConfiguration;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.io.ResourceLoader;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.HashMap;
import java.util.List;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(ClusterProperties.class)
@Import(ClusterStartupDdlLockConfiguration.class)
@ConditionalOnClass(ExtendedCluster.class)
public class ClusterConfiguration {

    @Bean
    static ClusterBootstrap clusterBootstrap(ConfigurableEnvironment environment) {
        return new ClusterBootstrap(environment);
    }

    @Bean(destroyMethod = "shutdown")
    public ExtendedClusterImpl cluster(ClusterProperties properties,
                                       ResourceLoader resourceLoader,
                                       ConfigurableEnvironment environment,
                                       ObjectProvider<ReactiveRedisConnectionFactory> redis) {
        MessageCodec codec = properties.isEnabled() ? new ClusterMessageCodec() : new FSTMessageCodec(() -> {
            FSTConfiguration configuration = FSTConfiguration.createDefaultConfiguration().setForceSerializable(true);
            configuration.setClassLoader(resourceLoader.getClassLoader());
            return configuration;
        });
        ConfiguredSeedDiscovery discovery = properties.isEnabled()
            ? new ConfiguredSeedDiscovery(properties, redis.getIfAvailable())
            : null;
        var interval = properties.getDiscovery().getRefreshInterval();
        if (discovery != null && (interval.isZero() || interval.isNegative())) {
            throw new IllegalArgumentException("jetlinks.cluster.discovery.refresh-interval must be positive");
        }
        List<Address> seeds = discovery == null ? List.of() : discovery.initialSeeds().block(Duration.ofSeconds(15));
        var boundTransport = new AtomicReference<Transport>();
        var tcp = new TcpTransportFactory();
        var config = new ClusterConfig()
            .transport(transport -> transport
                .port(properties.getPort())
                .messageCodec(codec)
                .transportFactory(transportConfig -> {
                    Transport transportHandle = tcp.createTransport(transportConfig);
                    if (discovery != null) {
                        boundTransport.set(transportHandle);
                    }
                    return transportHandle;
                }))
            .memberAlias(properties.getId())
            .externalHost(properties.getExternalHost())
            .externalPort(properties.getExternalPort())
            .membership(membership -> {
                var configured = membership.seedMembers(seeds);
                return properties.isEnabled() ? configured.namespace(properties.getName()) : configured;
            });
        if (properties.isEnabled()) {
            var metadata = new HashMap<>(Cluster.tags());
            metadata.put(Cluster.TAG_SCHEDULER_ID, environment.getProperty("rule.engine.server-id", properties.getId()));
            config = config.metadata(metadata);
        }

        var extended = new ExtendedClusterImpl(config) {
            private SeedReconciliation reconciliation;

            {
                startAwait();
                if (discovery != null) {
                    reconciliation = new SeedReconciliation(discovery, this, boundTransport.get(), interval);
                }
            }

            @Override
            public void shutdown() {
                try {
                    if (reconciliation != null) {
                        reconciliation.close();
                    }
                } finally {
                    super.shutdown();
                }
            }
        };
        return extended;
    }

    @Bean(destroyMethod = "shutdown")
    public InternalEventBus eventBus(ClusterProperties properties,
                                     ObjectProvider<ExtendedCluster> cluster,
                                     ObjectProvider<ScalecubeRpcManager> rpc,
                                     ObjectProvider<ReactiveRedisConnectionFactory> redis,
                                     ObjectProvider<EventBrokerProvider> providers) {
        String type = properties.eventBrokerType();
        if ("none".equals(type)) {
            return new InternalEventBus();
        }
        var context = new EventBrokerContext(properties.getId(), properties.getName(),
            cluster.getObject(), rpc.getObject(), redis.getIfAvailable());
        ClusterEventBroker broker = switch (type) {
            case "scalecube" -> new ScalecubeEventBroker(context);
            case "redis" -> new RedisEventBroker(context);
            default -> providers.orderedStream()
                .filter(provider -> type.equals(provider.getType()))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown jetlinks.cluster.event-broker.type: " + type))
                .create(context);
        };
        return new ClusterEventBus(properties.getId(), broker, properties.getEventBroker().getBufferSize());
    }

    @Bean
    public EventBusStorageManager eventBusStorageManager(ClusterManager clusterManager, EventBus eventBus) {
        return new EventBusStorageManager(clusterManager,
                                          eventBus,
                                          -1);
    }

    @Bean(initMethod = "startup", destroyMethod = "shutdown")
    public RedisClusterManager clusterManager(ClusterProperties properties, ReactiveRedisTemplate<Object, Object> template) {
        ServerNode node = ServerNode.builder()
            .id(properties.getId())
            .name(properties.getName())
            .host(properties.getExternalHost())
            .tags(new HashMap<>(Cluster.tags()))
            .build();
        return new RedisClusterManager(properties.getName(), node, template);
    }

    @Bean(initMethod = "startAwait", destroyMethod = "stopAwait")
    public ScalecubeRpcManager rpcManager(ExtendedCluster cluster, ClusterProperties properties) {
        return new ScalecubeRpcManager(cluster,
                                       () -> new RSocketServiceTransport()
                                           .serverTransportFactory(RSocketServerTransportFactory.tcp(properties.getRpcPort()))
                                           .clientTransportFactory(RSocketClientTransportFactory.tcp()))
            .externalHost(properties.getRpcExternalHost())
            .externalPort(properties.getRpcExternalPort());
    }


    @Configuration(proxyBeanMethods = false)
    @ConditionalOnProperty(prefix = "jetlinks.cluster", name = "enabled", havingValue = "true")
    static class ClusterConcurrencyConfiguration {
        @Bean
        ClusterTaskClaims clusterTaskClaims(ClusterProperties properties, ReactiveRedisConnectionFactory factory) {
            var redis = new ReactiveStringRedisTemplate(factory);
            String prefix = "jetlinks:cluster:{" + properties.getName() + "}:scheduled:";
            return (job, slot, retention) -> redis.opsForValue()
                .setIfAbsent(prefix + job + ":" + slot, "1", retention)
                .timeout(Duration.ofSeconds(3));
        }

        @Bean(destroyMethod = "close")
        AutoCloseable clusterLockRegistration(ClusterProperties properties, ReactiveRedisConnectionFactory factory) {
            String type = properties.lockType();
            if ("local".equals(type)) {
                return () -> { };
            }
            if (!"redis".equals(type)) {
                throw new IllegalArgumentException("Unknown jetlinks.cluster.lock.type: " + type);
            }
            var lock = properties.getLock();
            var manager = new RedisClusterReactiveLockManager(new ReactiveStringRedisTemplate(factory),
                properties.getName(), lock.getLeaseTime(), lock.getWaitTimeout());
            ReactiveLockHolder.setup(manager);
            return () -> ReactiveLockHolder.reset(manager);
        }
    }
}
