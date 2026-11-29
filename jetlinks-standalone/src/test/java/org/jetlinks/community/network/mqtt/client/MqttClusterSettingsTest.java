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
package org.jetlinks.community.network.mqtt.client;

import io.netty.handler.codec.mqtt.MqttQoS;
import io.vertx.core.Handler;
import io.vertx.core.buffer.Buffer;
import io.vertx.mqtt.MqttClient;
import io.vertx.mqtt.messages.MqttPublishMessage;
import org.jetlinks.community.configure.cluster.Cluster;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import reactor.core.Disposables;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class MqttClusterSettingsTest {
    @AfterEach
    void resetCluster() {
        Cluster.setup("default", "default", Map.of());
    }

    @Test
    void standaloneKeepsConfiguredClientAndFilterUnchanged() {
        var provider = new MqttClientProvider(null, null, new MockEnvironment());
        var config = new MqttClientProperties();
        config.setClientId("my-client");
        assertEquals("my-client", provider.convert(config).block(Duration.ofSeconds(1)).getClientId());
        assertNull(provider.sharedGroup());
        var wire = new VertxMqttClient("m");
        assertEquals("/device/+/up", wire.getCompleteTopic("/device/+/up"));
        verifyWireSubscriptions(wire, List.of("/device/+/up"), List.of("/device/+/up"));
        wire.setTopicPrefix("namespace/");
        assertEquals("namespace//device/+/up", wire.getCompleteTopic("/device/+/up"));
    }

    @Test
    void clusterPreservesLeadingSlashesAndManualSharedFilters() {
        Cluster.setup("node:1", "fleet", Map.of());
        var provider = new MqttClientProvider(null, null,
            new MockEnvironment().withProperty("jetlinks.cluster.enabled", "true"));
        assertEquals("client-node_1", provider.clusterClientId("client"));
        assertEquals("prefix-node_1-suffix", provider.clusterClientId("prefix-${cluster.id}-suffix"));
        assertEquals("client-node_1", provider.clusterClientId("client-node_1"));
        String shortened = provider.clusterClientId("a".repeat(160));
        assertEquals(128, shortened.length());
        assertTrue(shortened.endsWith("-node_1"));
        assertNotEquals(shortened, provider.clusterClientId("a".repeat(159) + "b"));

        var wire = new VertxMqttClient("m");
        wire.setClusterMode(true);
        wire.setSharedGroup(provider.sharedGroup());
        assertEquals("$share/jetlinks-fleet//device/+/up", wire.getCompleteTopic("/device/+/up"));
        assertEquals("$share/jetlinks-fleet/device/+/up", wire.getCompleteTopic("device/+/up"));
        assertEquals("/device/+/up", wire.parseTopic(wire.getCompleteTopic("/device/+/up")));
        assertEquals("device/+/up", wire.parseTopic(wire.getCompleteTopic("device/+/up")));
        verifyWireSubscriptions(wire, List.of("/device/+/up", "device/+/up"),
            List.of("$share/jetlinks-fleet//device/+/up", "$share/jetlinks-fleet/device/+/up"));
        wire.setTopicPrefix("/tenant/");
        assertEquals("$share/jetlinks-fleet//tenant/device/+/up", wire.getCompleteTopic("/device/+/up"));
        assertEquals("$share/custom/device/+/up", wire.getCompleteTopic("$share/custom/device/+/up"));
        assertEquals("$queue/device/+/up", wire.getCompleteTopic("$queue/device/+/up"));
        wire.setTopicPrefix("$share/custom/");
        assertEquals("$share/custom//device/+/up", wire.getCompleteTopic("/device/+/up"));

        for (String invalid : new String[]{"", "group/child", "+", "#"}) {
            provider.setClusterSharedGroup(invalid);
            assertThrows(IllegalArgumentException.class, provider::sharedGroup);
        }
    }

    @Test
    void incomingMessagesReachOnlyTheMatchingLeadingSlashVariant() {
        var wire = mock(MqttClient.class, RETURNS_SELF);
        when(wire.isConnected()).thenReturn(true);
        var client = new VertxMqttClient("m");
        client.setClusterMode(true);
        client.setSharedGroup("test-group");
        client.setClient(wire);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Handler<MqttPublishMessage>> publish = ArgumentCaptor.forClass(Handler.class);
        verify(wire).publishHandler(publish.capture());
        List<String> withSlash = new ArrayList<>();
        List<String> withoutSlash = new ArrayList<>();
        var subscriptions = Disposables.composite();
        try {
            subscriptions.add(client.subscribe(List.of("/device/+/up"), 1).subscribe(msg -> withSlash.add(msg.getTopic())));
            subscriptions.add(client.subscribe(List.of("device/+/up"), 1).subscribe(msg -> withoutSlash.add(msg.getTopic())));
            var received = mock(MqttPublishMessage.class);
            when(received.topicName()).thenReturn("$share/test-group//device/one/up", "device/two/up");
            when(received.payload()).thenReturn(Buffer.buffer("payload"));
            when(received.qosLevel()).thenReturn(MqttQoS.AT_MOST_ONCE);
            publish.getValue().handle(received);
            publish.getValue().handle(received);
            assertEquals(List.of("/device/one/up"), withSlash);
            assertEquals(List.of("device/two/up"), withoutSlash);
        } finally {
            subscriptions.dispose();
        }
    }

    private static void verifyWireSubscriptions(VertxMqttClient client, List<String> input, List<String> expected) {
        var wire = mock(MqttClient.class, RETURNS_SELF);
        when(wire.isConnected()).thenReturn(true);
        client.setClient(wire);
        var subscription = client.subscribe(input, 1).subscribe();
        try {
            expected.forEach(filter -> verify(wire).subscribe(eq(filter), eq(1), any()));
        } finally {
            subscription.dispose();
        }
    }
}
