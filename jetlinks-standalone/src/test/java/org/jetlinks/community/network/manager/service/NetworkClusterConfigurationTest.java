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
package org.jetlinks.community.network.manager.service;

import org.jetlinks.community.configure.cluster.Cluster;
import org.jetlinks.community.network.manager.entity.NetworkConfigEntity;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class NetworkClusterConfigurationTest {
    @AfterEach
    void resetCluster() {
        Cluster.setup("default", "default", Map.of());
    }

    @Test
    void choosesExactNodeThenTagsAndSkipsWhenMissing() {
        Cluster.setup("node-a", "fleet", Map.of("role", "gateway"));
        var config = new NetworkConfigEntity();
        config.setShareCluster(false);
        config.setConfiguration(Map.of("port", 9999));
        var tagged = profile("other", Map.of("role", "gateway"), 7002);
        var exact = profile("node-a", Map.of("role", "other"), 7001);
        config.setCluster(List.of(tagged, exact));
        assertEquals(7001, config.getConfig(Cluster.id()).orElseThrow().get("port"));
        config.setCluster(List.of(tagged));
        assertEquals(7002, config.getConfig(Cluster.id()).orElseThrow().get("port"));
        Cluster.setup("node-b", "fleet", Map.of("role", "core"));
        assertTrue(config.getConfig(Cluster.id()).isEmpty());
        config.setCluster(List.of());
        assertTrue(config.getConfig(Cluster.id()).isEmpty());
        config.setShareCluster(null);
        assertEquals(9999, config.getConfig(Cluster.id()).orElseThrow().get("port"));
    }

    private NetworkConfigEntity.Configuration profile(String id, Map<String, String> tags, int port) {
        var profile = new NetworkConfigEntity.Configuration();
        profile.setServerId(id);
        profile.setTags(tags);
        profile.setConfiguration(Map.of("port", port));
        return profile;
    }
}
