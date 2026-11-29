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
package org.jetlinks.community.configure.cluster.discovery;

import io.scalecube.net.Address;
import org.jetlinks.community.configure.cluster.ClusterProperties;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.data.redis.core.ReactiveZSetOperations;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ConfiguredSeedDiscoveryTest {
    @Test
    void dnsUsesConfiguredGossipPortAndSkipsSelf() {
        var props = properties("k8s-dns");
        props.setPort(7010);
        props.getDiscovery().getK8sDns().setServiceName("localhost");
        var dns = new ConfiguredSeedDiscovery(props, (ReactiveStringRedisTemplate) null);
        var discovered = dns.discoverSeeds().block(Duration.ofSeconds(3));
        assertFalse(discovered.isEmpty());
        assertTrue(discovered.stream().allMatch(address -> address.port() == 7010));
        Address self = discovered.get(0);
        dns.registerSelf(self).block(Duration.ofSeconds(1));
        assertFalse(dns.discoverSeeds().block(Duration.ofSeconds(3)).contains(self));
    }

    @Test
    @SuppressWarnings("unchecked")
    void compositeMergesFixedSeedsWithLiveRedisEntriesAndRegistersWithTtl() {
        var props = properties("composite");
        props.setSeeds(List.of("", "  192.0.2.1:7001  ", " "));
        var redis = mock(ReactiveStringRedisTemplate.class);
        ReactiveValueOperations<String, String> values = mock(ReactiveValueOperations.class);
        ReactiveZSetOperations<String, String> index = mock(ReactiveZSetOperations.class);
        String key = "jetlinks:cluster:{test}:seeds";
        when(redis.opsForValue()).thenReturn(values);
        when(redis.opsForZSet()).thenReturn(index);
        when(values.set(startsWith(key + ":node:"), eq("192.0.2.5:7001"), eq(Duration.ofSeconds(30))))
            .thenReturn(Mono.just(true));
        when(redis.delete(anyString())).thenReturn(Mono.just(1L));
        when(index.add(eq(key), anyString(), anyDouble())).thenReturn(Mono.just(true));
        when(index.remove(eq(key), anyString())).thenReturn(Mono.just(1L));
        when(index.removeRangeByScore(eq(key), any())).thenReturn(Mono.just(1L));
        when(index.rangeByScore(eq(key), any())).thenReturn(Flux.just(key + ":other", key + ":expired", key + ":same"));
        when(values.get(key + ":other")).thenReturn(Mono.just("192.0.2.2:7001"));
        when(values.get(key + ":expired")).thenReturn(Mono.empty());
        when(values.get(key + ":same")).thenReturn(Mono.just("192.0.2.1:7001"));
        var discovery = new ConfiguredSeedDiscovery(props, redis);
        discovery.registerSelf(Address.from("192.0.2.5:7001")).block(Duration.ofSeconds(1));
        var result = discovery.discoverSeeds().block(Duration.ofSeconds(1));
        assertEquals(2, result.size());
        assertTrue(result.containsAll(List.of(Address.from("192.0.2.1:7001"), Address.from("192.0.2.2:7001"))));
        assertEquals(Duration.ofSeconds(10), discovery.renewalInterval());
        discovery.unregisterSelf().block(Duration.ofSeconds(1));
        verify(redis).delete(startsWith(key + ":node:"));
        verify(index).remove(eq(key), startsWith(key + ":node:"));
    }

    private ClusterProperties properties(String type) {
        var properties = new ClusterProperties();
        properties.setEnabled(true);
        properties.setName("test");
        properties.setId("node");
        properties.getDiscovery().setType(type);
        return properties;
    }
}
