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

import io.scalecube.cluster.Member;
import org.jetlinks.community.configure.cluster.event.ClusterEventBus;
import org.jetlinks.core.event.Subscription;
import org.jetlinks.supports.event.InternalEventBus;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.StaticListableBeanFactory;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

class ClusterFoundationTest {
    @Test
    void standaloneKeepsNativeBusAndDefaultIdentity() {
        try {
            new ApplicationContextRunner().withUserConfiguration(BootstrapOnly.class)
                .withPropertyValues("jetlinks.cluster.event-broker.type=redis", "jetlinks.cluster.id=previous-standalone-id")
                .run(context -> {
                    assertEquals("default", Cluster.id());
                    assertEquals("default", Cluster.safeId());
                    assertEquals("default", context.getEnvironment().getProperty("jetlinks.cluster.id"));
                    var beans = new StaticListableBeanFactory();
                    var properties = new ClusterProperties();
                    properties.getEventBroker().setType("redis");
                    var bus = new ClusterConfiguration().eventBus(properties, beans.getBeanProvider(org.jetlinks.supports.scalecube.ExtendedCluster.class),
                        beans.getBeanProvider(org.jetlinks.supports.scalecube.rpc.ScalecubeRpcManager.class),
                        beans.getBeanProvider(ReactiveRedisConnectionFactory.class),
                        beans.getBeanProvider(org.jetlinks.community.configure.cluster.event.EventBrokerProvider.class));
                    try {
                        assertEquals(InternalEventBus.class, bus.getClass());
                        assertEquals(0L, bus.publish("/test", "local").block(Duration.ofSeconds(1)));
                    } finally {
                        bus.shutdown();
                    }
                });
        } finally {
            Cluster.setup("default", "default", Map.of());
        }
    }

    @Test
    void derivesIdentityBeforeBeansAndKeepsExplicitServerId() {
        try {
            new ApplicationContextRunner().withUserConfiguration(BootstrapOnly.class)
                .withPropertyValues("jetlinks.cluster.enabled=true", "jetlinks.cluster.data-dir-lock.enabled=false",
                    "POD_NAME=core-0", "POD_IP=10.2.1.8", "server.port=8848",
                    "jetlinks.cluster.tags.role=core", "jetlinks.server-id=device-core")
                .run(context -> {
                    assertEquals("core-0", Cluster.id());
                    assertEquals("core", Cluster.tags().get("role"));
                    assertEquals("8848", Cluster.tags().get("port"));
                    assertEquals("core-0", context.getEnvironment().getProperty("rule.engine.server-id"));
                    assertEquals("device-core", context.getEnvironment().getProperty("jetlinks.server-id"));
                    assertEquals("10.2.1.8", context.getEnvironment().getProperty("jetlinks.cluster.rpc-external-host"));
                    assertThrows(UnsupportedOperationException.class, () -> Cluster.tags().put("role", "gateway"));
                });
        } finally {
            Cluster.setup("default", "default", Map.of());
        }
    }

    @Test
    void bindsDocumentedEnvironmentAliases() throws Exception {
        var env = new StandardEnvironment();
        env.getPropertySources().replace("systemEnvironment", new SystemEnvironmentPropertySource("systemEnvironment", Map.of(
            "JETLINKS_CLUSTER_ENABLED", "true",
            "JETLINKS_CLUSTER_DATA_DIR_LOCK_ENABLED", "false",
            "JETLINKS_CLUSTER_EXTERNAL_HOST", "10.9.8.7",
            "JETLINKS_CLUSTER_DISCOVERY_K8S_DNS_SERVICE_NAME", "jetlinks.svc.local",
            "JETLINKS_CLUSTER_EVENT_BROKER_TYPE", "redis",
            "JETLINKS_CLUSTER_EVENT_BROKER_BUFFER_SIZE", "128",
            "JETLINKS_CLUSTER_RULE_ENGINE_SCHEDULER_TAGS_ROLE", "core")));
        var bootstrap = new ClusterBootstrap(env);
        try {
            bootstrap.postProcessBeanFactory(null);
            var bound = Binder.get(env).bind("jetlinks.cluster", ClusterProperties.class).get();
            assertEquals("10.9.8.7", bound.getExternalHost());
            assertEquals("jetlinks.svc.local", bound.getDiscovery().getK8sDns().getServiceName());
            assertEquals("redis", bound.eventBrokerType());
            assertEquals(128, bound.getEventBroker().getBufferSize());
            assertEquals(4096, new ClusterProperties().getEventBroker().getBufferSize());
            assertEquals(Map.of("role", "core"), bound.getRuleEngine().getSchedulerTags());
        } finally {
            bootstrap.destroy();
            Cluster.setup("default", "default", Map.of());
        }
    }

    @Test
    void dataDirectoryLockRejectsSecondOwnerAndReopensAfterClose(@TempDir Path directory) throws Exception {
        try (DataDirectoryLock first = DataDirectoryLock.acquire(directory)) {
            var error = assertThrows(IllegalStateException.class, () -> DataDirectoryLock.acquire(directory));
            assertTrue(error.getMessage().contains("共享 ./data"));
        }
        try (DataDirectoryLock reopened = DataDirectoryLock.acquire(directory)) {
            assertTrue(java.nio.file.Files.exists(directory.resolve(".cluster-node.lock")));
        }
    }

    @Test
    void secondProcessCannotOpenDataDirectory(@TempDir Path directory) throws Exception {
        try (var held = DataDirectoryLock.acquire(directory)) {
            var javaBin = Path.of(System.getProperty("java.home"), "bin", "java");
            Process process = new ProcessBuilder(javaBin.toString(), "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                SecondNode.class.getName(), directory.toString()).redirectErrorStream(true).start();
            try {
                assertTrue(process.waitFor(10, TimeUnit.SECONDS));
                String output = new String(process.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8);
                assertEquals(17, process.exitValue(), output);
                assertTrue(output.contains(".cluster-node.lock"), output);
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                }
            }
        }
    }

    public static class SecondNode {
        public static void main(String[] args) throws Exception {
            try (var ignored = DataDirectoryLock.acquire(Path.of(args[0]))) {
                System.exit(2);
            } catch (IllegalStateException conflict) {
                System.out.println(conflict.getMessage());
                System.exit(17);
            }
        }
    }

    @Test
    void initiallyIsolatedClustersJoinViaSeedRefreshAndRouteEventsOverRpc() throws Exception {
        ClusterConfiguration config = new ClusterConfiguration();
        String namespace = "m1-" + UUID.randomUUID();
        var leftProperties = node("left", namespace);
        var rightProperties = node("right", namespace);
        // Mutate the static strategy's source to stand in for a changed DNS/Redis result.
        var refreshedSeeds = new CopyOnWriteArrayList<String>();
        rightProperties.setSeeds(refreshedSeeds);
        var environment = new StandardEnvironment();
        var redis = new StaticListableBeanFactory().getBeanProvider(ReactiveRedisConnectionFactory.class);

        Cluster.setup("left", namespace, Map.of("role", "gateway"));
        var left = config.cluster(leftProperties, new DefaultResourceLoader(), environment, redis);
        try {
            Cluster.setup("right", namespace, Map.of("role", "core"));
            var right = config.cluster(rightProperties, new DefaultResourceLoader(), environment, redis);
            try {
                assertTrue(left.otherMembers().isEmpty());
                assertTrue(right.otherMembers().isEmpty());
                refreshedSeeds.add(left.member().address().toString());
                await().atMost(Duration.ofSeconds(12)).until(() -> left.otherMembers().size() == 1 && right.otherMembers().size() == 1);
                Member peer = left.otherMembers().iterator().next();
                assertEquals("core", left.<Map<String, String>>metadata(peer).orElseThrow().get("role"));

                var leftRpc = config.rpcManager(left, leftProperties);
                var rightRpc = config.rpcManager(right, rightProperties);
                leftRpc.startAwait();
                try {
                    rightRpc.startAwait();
                    try {
                        verifyRpcDelivery(left, right, leftRpc, rightRpc, namespace);
                    } finally {
                        rightRpc.stopAwait();
                    }
                } finally {
                    leftRpc.stopAwait();
                }
            } finally {
                right.shutdown();
                right.onShutdown().block(Duration.ofSeconds(5));
            }
        } finally {
            left.shutdown();
            left.onShutdown().block(Duration.ofSeconds(5));
            Cluster.setup("default", "default", Map.of());
        }
    }

    private void verifyRpcDelivery(org.jetlinks.supports.scalecube.ExtendedCluster left,
                                   org.jetlinks.supports.scalecube.ExtendedCluster right,
                                   org.jetlinks.supports.scalecube.rpc.ScalecubeRpcManager leftRpc,
                                   org.jetlinks.supports.scalecube.rpc.ScalecubeRpcManager rightRpc,
                                   String namespace) throws InterruptedException {
        var leftBus = new ClusterEventBus("left", new org.jetlinks.community.configure.cluster.event.ScalecubeEventBroker(
            new org.jetlinks.community.configure.cluster.event.EventBrokerContext("left", namespace, left, leftRpc, null)));
        var rightBus = new ClusterEventBus("right", new org.jetlinks.community.configure.cluster.event.ScalecubeEventBroker(
            new org.jetlinks.community.configure.cluster.event.EventBrokerContext("right", namespace, right, rightRpc, null)));
        var remote = new LinkedBlockingQueue<String>();
        var localOnly = new LinkedBlockingQueue<String>();
        var sameNodeBroker = new LinkedBlockingQueue<String>();
        var remoteSubscription = rightBus.subscribe(Subscription.of("receiver", "/m1/**", Subscription.Feature.justBroker), String.class)
            .subscribe(remote::add);
        var localSubscription = rightBus.subscribe(Subscription.of("database", "/m1/**", Subscription.Feature.justLocal), String.class)
            .subscribe(localOnly::add);
        var originSubscription = leftBus.subscribe(Subscription.of("origin", "/m1/**", Subscription.Feature.justBroker), String.class)
            .subscribe(sameNodeBroker::add);
        try {
            await().atMost(Duration.ofSeconds(15)).until(() -> leftBus.publish("/m1/rpc", "ping").block(Duration.ofSeconds(1)) == 1L);
            assertEquals("ping", remote.poll(6, TimeUnit.SECONDS));
            assertNull(localOnly.poll(200, TimeUnit.MILLISECONDS));
            assertNull(sameNodeBroker.poll(200, TimeUnit.MILLISECONDS));
        } finally {
            remoteSubscription.dispose();
            localSubscription.dispose();
            originSubscription.dispose();
            leftBus.shutdown();
            rightBus.shutdown();
        }
    }

    private ClusterProperties node(String id, String namespace) {
        var properties = new ClusterProperties();
        properties.setEnabled(true);
        properties.setId(id);
        properties.setName(namespace);
        properties.getDiscovery().setType("static");
        properties.getDiscovery().setRefreshInterval(Duration.ofMillis(200));
        return properties;
    }

    @Configuration(proxyBeanMethods = false)
    static class BootstrapOnly {
        @Bean
        static ClusterBootstrap bootstrap(ConfigurableEnvironment environment) {
            return new ClusterBootstrap(environment);
        }
    }
}
