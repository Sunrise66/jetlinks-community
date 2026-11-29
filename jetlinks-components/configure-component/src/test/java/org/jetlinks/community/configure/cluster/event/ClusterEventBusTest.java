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
package org.jetlinks.community.configure.cluster.event;

import io.netty.buffer.Unpooled;
import org.jetlinks.core.event.Subscription;
import org.jetlinks.core.event.TopicPayload;
import org.jetlinks.core.message.property.ReportPropertyMessage;
import org.junit.jupiter.api.Test;
import org.jetlinks.supports.event.InternalEventBus.SubscriptionInfo;
import reactor.core.publisher.Sinks;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.List;
import java.util.Map;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

class ClusterEventBusTest {
    @Test
    void forwardsOnlyMatchedTopicsAndOneRemoteSharedGroupWithOriginalPayloads() throws Exception {
        var network = new Network();
        var a = new ClusterEventBus("a", network.peer("a"));
        var b = new ClusterEventBus("b", network.peer("b"));
        var c = new ClusterEventBus("c", network.peer("c"));
        var both = new LinkedBlockingQueue<Object>();
        var shared = new LinkedBlockingQueue<String>();
        var locallyShared = new LinkedBlockingQueue<String>();
        var unneeded = new LinkedBlockingQueue<String>();
        List<Disposable> subscriptions = new ArrayList<>();
        try {
            subscriptions.add(a.subscribe(Subscription.of("local-group", "/shared/local", Subscription.Feature.clusterSharedFeatures), String.class)
                .subscribe(locallyShared::add));
            subscriptions.add(b.subscribe(Subscription.of("all", "/data/**", Subscription.Feature.clusterFeatures))
                .subscribe(payload -> both.add(payload.getPayload())));
            for (var bus : List.of(b, c)) {
                subscriptions.add(bus.subscribe(Subscription.of("remote-group", "/shared/remote", Subscription.Feature.clusterSharedFeatures), String.class)
                    .subscribe(shared::add));
                subscriptions.add(bus.subscribe(Subscription.of("local-group", "/shared/local", Subscription.Feature.clusterSharedFeatures), String.class)
                    .subscribe(unneeded::add));
            }
            await().atMost(Duration.ofSeconds(10)).until(() ->
                a.publish("/data/ready", "ready").block(Duration.ofSeconds(1)) == 1);
            assertEquals("ready", both.poll(2, TimeUnit.SECONDS));
            var map = Map.of("temperature", 20);
            var message = new ReportPropertyMessage();
            message.setDeviceId("dev-01");
            message.setProperties(Map.of("temperature", 20));
            a.publish("/data/map", map).block(Duration.ofSeconds(1));
            a.publish("/data/message", message).block(Duration.ofSeconds(1));
            var data = List.of(both.poll(2, TimeUnit.SECONDS), both.poll(2, TimeUnit.SECONDS));
            assertTrue(data.contains(map));
            var decoded = data.stream().filter(ReportPropertyMessage.class::isInstance)
                .map(ReportPropertyMessage.class::cast).findFirst().orElseThrow();
            assertEquals("dev-01", decoded.getDeviceId());
            assertEquals(20, decoded.getProperties().get("temperature"));

            var buffer = Unpooled.buffer().writeInt(42);
            try {
                a.publish("/data/netty", TopicPayload.of("/nested", buffer)).block(Duration.ofSeconds(1));
                assertEquals(1, buffer.refCnt());
                var received = assertInstanceOf(TopicPayload.class, both.poll(2, TimeUnit.SECONDS));
                assertEquals(42, assertInstanceOf(io.netty.buffer.ByteBuf.class, received.getPayload()).getInt(0));
            } finally {
                buffer.release();
            }

            await().atMost(Duration.ofSeconds(10)).until(() ->
                a.publish("/shared/remote", "shared").block(Duration.ofSeconds(1)) == 1);
            assertEquals("shared", shared.poll(2, TimeUnit.SECONDS));
            assertNull(shared.poll(300, TimeUnit.MILLISECONDS));
            assertEquals(1L, a.publish("/shared/local", "here").block(Duration.ofSeconds(1)));
            assertEquals("here", locallyShared.poll(1, TimeUnit.SECONDS));
            assertNull(unneeded.poll(300, TimeUnit.MILLISECONDS));
            assertEquals(0L, a.publish("/unmatched", "unused").block(Duration.ofSeconds(1)));
        } finally {
            subscriptions.forEach(Disposable::dispose);
            a.shutdown();
            b.shutdown();
            c.shutdown();
        }
    }

    @Test
    void dropsAtBoundedQueueWithoutWaitingForRemoteDelivery() {
        var network = new Network();
        network.holdDeliveries = true;
        var sender = new ClusterEventBus("a", network.peer("a"), 8);
        var receiver = new ClusterEventBus("b", network.peer("b"), 8);
        var local = new java.util.concurrent.atomic.AtomicInteger();
        var localSubscription = sender.subscribe(Subscription.of("local", "/slow", Subscription.Feature.justLocal))
            .subscribe(payload -> local.incrementAndGet());
        var remoteSubscription = receiver.subscribe(Subscription.of("remote", "/slow", Subscription.Feature.justBroker))
            .subscribe();
        try {
            await().atMost(Duration.ofSeconds(8)).until(() ->
                sender.publish("/slow", "ready").block(Duration.ofSeconds(1)) == 2);
            int start = local.get();
            for (int i = 0; i < 400; i++) {
                sender.publish("/slow", i).block(Duration.ofSeconds(1));
            }
            assertEquals(start + 400, local.get());
            assertTrue(sender.droppedEvents() > 0);
        } finally {
            localSubscription.dispose();
            remoteSubscription.dispose();
            sender.shutdown();
            receiver.shutdown();
        }
    }

    @Test
    void failingSubscribersDoNotPreventSameOrLowerPriorityDelivery() throws Exception {
        var network = new Network();
        var sender = new ClusterEventBus("sender", network.peer("sender"));
        var receiver = new ClusterEventBus("receiver", network.peer("receiver"));
        var delivered = new LinkedBlockingQueue<String>();
        var failures = new java.util.concurrent.atomic.AtomicInteger();
        String topic = "/dispatch";
        var route = receiver.subscribe(subscription("route", topic, 2)).subscribe();
        var matched = receiver.getSubscriptionTable().append(topic);

        // Install the handlers directly to exercise failures at the dispatch boundary.
        matched.subscribe0(SubscriptionInfo.of(subscription("sync", topic, 1), matched, (info, payload) -> {
            failures.incrementAndGet();
            throw new IllegalStateException("synchronous test failure");
        }));
        matched.subscribe0(SubscriptionInfo.of(subscription("async", topic, 1), matched, (info, payload) ->
            Mono.delay(Duration.ofMillis(50)).then(Mono.defer(() -> {
                failures.incrementAndGet();
                return Mono.error(new IllegalStateException("asynchronous test failure"));
            }))));
        matched.subscribe0(SubscriptionInfo.of(subscription("same-priority", topic, 1), matched, (info, payload) ->
            Mono.fromRunnable(() -> delivered.add("same-priority"))));
        matched.subscribe0(SubscriptionInfo.of(subscription("lower-priority", topic, 2), matched, (info, payload) ->
            Mono.fromRunnable(() -> delivered.add("lower-priority"))));

        try {
            await().atMost(Duration.ofSeconds(8)).until(() -> sender.publish(topic, "event").block(Duration.ofSeconds(1)) == 1);
            assertEquals("same-priority", delivered.poll(2, TimeUnit.SECONDS));
            assertEquals("lower-priority", delivered.poll(2, TimeUnit.SECONDS));
            assertEquals(2, failures.get());
        } finally {
            route.dispose();
            sender.shutdown();
            receiver.shutdown();
        }
    }

    @Test
    void longRunningPublisherUsesRoutesAddedAfterSubscription() throws Exception {
        var network = new Network();
        var sender = new ClusterEventBus("sender", network.peer("sender"));
        var existing = new ClusterEventBus("existing", network.peer("existing"));
        var newPeer = new ClusterEventBus("new", network.peer("new"));
        var first = new LinkedBlockingQueue<String>();
        var second = new LinkedBlockingQueue<String>();
        var events = Sinks.many().unicast().<String>onBackpressureBuffer();
        String topic = "/moving";
        var initial = existing.subscribe(subscription("initial", topic, 1), String.class).filter(value -> !value.equals("probe")).subscribe(first::add);

        try {
            await().atMost(Duration.ofSeconds(8)).until(() -> sender.publish(topic, "probe").block(Duration.ofSeconds(1)) == 1);
            var publishing = sender.publish(topic, events.asFlux()).toFuture();
            assertEquals(Sinks.EmitResult.OK, events.tryEmitNext("before"));
            assertEquals("before", first.poll(2, TimeUnit.SECONDS));
            var joined = newPeer.subscribe(subscription("joined", topic, 1), String.class).filter(value -> !value.equals("probe")).subscribe(second::add);
            try {
                await().atMost(Duration.ofSeconds(8)).until(() -> sender.publish(topic, "probe").block(Duration.ofSeconds(1)) == 2);
                assertEquals(Sinks.EmitResult.OK, events.tryEmitNext("after"));
                assertEquals("after", first.poll(2, TimeUnit.SECONDS));
                assertEquals("after", second.poll(2, TimeUnit.SECONDS));
                events.tryEmitComplete();
                publishing.get(2, TimeUnit.SECONDS);
            } finally {
                joined.dispose();
                publishing.cancel(true);
            }
        } finally {
            initial.dispose();
            sender.shutdown();
            existing.shutdown();
            newPeer.shutdown();
        }
    }

    private static Subscription subscription(String subscriber, String topic, int priority) {
        return Subscription.builder().subscriberId(subscriber).topics(topic).justBroker().priority(priority).build();
    }

    private static final class Network {
        private boolean holdDeliveries;
        private final Map<String, Consumer<byte[]>> receivers = new ConcurrentHashMap<>();

        ClusterEventBroker peer(String node) {
            return new ClusterEventBroker() {
                @Override
                public Disposable listen(Consumer<byte[]> receiver) {
                    receivers.put(node, receiver);
                    return () -> receivers.remove(node, receiver);
                }

                @Override
                public Mono<Void> announce(byte[] snapshot) {
                    return Mono.fromRunnable(() -> receivers.values().forEach(receiver -> receiver.accept(snapshot)));
                }

                @Override
                public Mono<Void> send(String nodeId, byte[] event) {
                    if (holdDeliveries) {
                        return Mono.never();
                    }
                    return Mono.fromRunnable(() -> {
                        receivers.get(nodeId).accept(event);
                        receivers.get(nodeId).accept(event);
                        // Emulate a broker echo to exercise the sender identity check.
                        receivers.get(node).accept(event);
                    });
                }
            };
        }
    }
}
