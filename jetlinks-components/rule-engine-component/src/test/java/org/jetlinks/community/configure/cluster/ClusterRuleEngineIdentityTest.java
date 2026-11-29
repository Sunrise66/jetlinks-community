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

import org.jetlinks.community.rule.engine.configuration.RuleEngineProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.ConfigurableEnvironment;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ClusterRuleEngineIdentityTest {
    private final ApplicationContextRunner context = new ApplicationContextRunner()
        .withUserConfiguration(IdentityConfiguration.class)
        .withPropertyValues("jetlinks.cluster.enabled=true", "jetlinks.cluster.data-dir-lock.enabled=false",
            "jetlinks.cluster.external-host=10.9.8.7", "HOSTNAME=worker", "POD_NAME=");

    @AfterEach
    void resetIdentity() {
        Cluster.setup("default", "default", Map.of());
    }

    @Test
    void fixedGossipPortsDeriveDistinctStableClusterAndRuleEngineIdsOnOneHost() {
        for (int boot = 0; boot < 2; boot++) {
            assertIdentity("worker:7001", "jetlinks.cluster.port=7001");
            assertIdentity("worker:7002", "jetlinks.cluster.port=7002");
        }
        assertIdentity("worker:27101", "jetlinks.cluster.port=7001", "jetlinks.cluster.external-port=27101");
        assertIdentity("10.9.8.7:7002", "HOSTNAME=127.0.0.1", "jetlinks.cluster.port=7002");
        assertIdentity("10.9.8.8:7003", "HOSTNAME=localhost", "POD_IP=10.9.8.8",
            "jetlinks.cluster.external-host=gossip.example", "jetlinks.cluster.port=7003");
    }

    @Test
    void podIdentityAndExplicitIdentityTakePriority() {
        assertIdentity("cluster-0", "POD_NAME=cluster-0", "jetlinks.cluster.port=7001");
        assertIdentity("cluster-1", "POD_NAME=cluster-1", "jetlinks.cluster.port=7001");
        assertIdentity("explicit", "POD_NAME=cluster-0", "jetlinks.cluster.id=explicit");
    }

    @Test
    void dynamicPortsDeriveDistinctHostQualifiedIdentities() {
        String[] ids = new String[2];
        for (int index = 0; index < ids.length; index++) {
            int current = index;
            context.withPropertyValues("jetlinks.cluster.port=0").run(ctx -> {
                ids[current] = Cluster.id();
                assertTrue(ids[current].matches("worker-[0-9a-f]{8}"));
                assertEquals(ids[current], ctx.getBean(RuleEngineProperties.class).getServerId());
            });
        }
        assertNotEquals(ids[0], ids[1]);
    }

    private void assertIdentity(String expected, String... properties) {
        context.withPropertyValues(properties).run(ctx -> {
            assertEquals(expected, Cluster.id());
            assertEquals(expected, ctx.getBean(ClusterProperties.class).getId());
            assertEquals(expected, ctx.getBean(RuleEngineProperties.class).getServerId());
        });
    }

    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties({RuleEngineProperties.class, ClusterProperties.class})
    static class IdentityConfiguration {
        @Bean
        static ClusterBootstrap bootstrap(ConfigurableEnvironment environment) {
            return new ClusterBootstrap(environment);
        }
    }
}
