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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Cache;
import lombok.extern.slf4j.Slf4j;
import org.jetlinks.core.event.Subscription.Feature;
import org.jetlinks.core.event.TopicPayload;
import org.jetlinks.core.topic.Topic;
import org.jetlinks.core.trace.TraceHolder;
import org.jetlinks.supports.event.InternalEventBus;
import org.reactivestreams.Publisher;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.util.context.Context;
import reactor.util.context.ContextView;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

@Slf4j
public final class ClusterEventBus extends InternalEventBus {
    public static final int DEFAULT_BUFFER_SIZE = 4096;
    private static final int DISPATCH_PREFETCH = 64;
    static final int MAX_FRAME_BYTES = 4 * 1024 * 1024;
    private static final Duration ROUTE_REFRESH = Duration.ofSeconds(5);
    private static final Duration ROUTE_EXPIRY = ROUTE_REFRESH.multipliedBy(4);
    private static final ObjectMapper WIRE = new ObjectMapper();

    private final String nodeId;
    private final ClusterEventBroker broker;
    private final Disposable.Composite connections = Disposables.composite();
    private final Map<SubscriptionInfo, EventRoute> localRoutes = new ConcurrentHashMap<>();
    private final Map<String, PeerRoutes> peers = new HashMap<>();
    private volatile Topic<PeerRoute> remoteRoutes = Topic.createRoot();
    private final AtomicLong revision = new AtomicLong(System.currentTimeMillis() << 20);
    private final AtomicLong dropped = new AtomicLong();
    private final Cache<String, Boolean> receivedEvents = Caffeine.newBuilder().maximumSize(32_768)
        .expireAfterWrite(Duration.ofSeconds(15)).build();
    private final Sinks.Many<Long> routeChanges = Sinks.many().multicast().directBestEffort();
    private final Sinks.Many<Outbound> outbound;
    private final Sinks.Many<EventEnvelope> inbound;

    public ClusterEventBus(String nodeId, ClusterEventBroker broker) {
        this(nodeId, broker, DEFAULT_BUFFER_SIZE);
    }

    public ClusterEventBus(String nodeId, ClusterEventBroker broker, int bufferSize) {
        if (bufferSize <= 0) {
            throw new IllegalArgumentException("jetlinks.cluster.event-broker.buffer-size must be positive");
        }
        this.nodeId = nodeId;
        this.broker = broker;
        outbound = Sinks.many().unicast().onBackpressureBuffer(new ArrayBlockingQueue<>(bufferSize));
        inbound = Sinks.many().unicast().onBackpressureBuffer(new ArrayBlockingQueue<>(bufferSize));
        try {
            connections.add(outbound.asFlux().publishOn(Schedulers.parallel(), DISPATCH_PREFETCH)
                .flatMap(work -> send(work), 16).subscribe());
            connections.add(inbound.asFlux().publishOn(Schedulers.parallel(), DISPATCH_PREFETCH)
                .flatMap(event -> dispatch(event).onErrorResume(error -> {
                    reportDrop("receive", error);
                    return Mono.empty();
                }), 16).subscribe());
            connections.add(broker.listen(this::receive));
            connections.add(broker.departedNodes().subscribe(this::removePeer));
            connections.add(Flux.merge(routeChanges.asFlux(), broker.joinedNodes().map(node -> 0L),
                Flux.interval(Duration.ZERO, ROUTE_REFRESH))
                .onBackpressureLatest()
                .publishOn(Schedulers.parallel(), 1)
                .concatMap(tick -> publishRoutes().onErrorResume(error -> {
                    log.warn("Could not announce cluster event routes: {}", error.toString());
                    return Mono.empty();
                }), 0)
                .subscribe());
        } catch (RuntimeException error) {
            shutdown();
            throw error;
        }
    }

    @Override
    protected void subscribeCluster(SubscriptionInfo info) {
        localRoutes.put(info, new EventRoute(info.getTopicString(),
            Feature.shared.in(info.getFeatures()) ? info.getSubscriber() : null));
        routeChanges.tryEmitNext(0L);
    }

    @Override
    protected void unsubscribeCluster(SubscriptionInfo info) {
        localRoutes.remove(info);
        routeChanges.tryEmitNext(0L);
    }

    private Mono<Void> publishRoutes() {
        return Mono.defer(() -> {
            expirePeers();
            var snapshot = EventEnvelope.routes(nodeId, localRoutes.values().stream().distinct().toList(),
                revision.incrementAndGet());
            return Mono.fromCallable(() -> WIRE.writeValueAsBytes(snapshot)).flatMap(broker::announce);
        });
    }

    private synchronized void receiveRoutes(EventEnvelope frame) {
        PeerRoutes previous = peers.get(frame.originNodeId());
        if (previous != null && frame.revision() <= previous.revision()) {
            return;
        }
        List<EventRoute> routes = List.copyOf(frame.routes());
        peers.put(frame.originNodeId(), new PeerRoutes(frame.revision(), System.nanoTime(), routes));
        if (previous == null || !routes.equals(previous.routes())) {
            rebuildRoutes();
        }
    }

    private synchronized void expirePeers() {
        long now = System.nanoTime();
        if (peers.values().removeIf(peer -> now - peer.updated() > ROUTE_EXPIRY.toNanos())) {
            rebuildRoutes();
        }
    }

    private synchronized void removePeer(String id) {
        if (peers.remove(id) != null) {
            rebuildRoutes();
        }
    }

    private void rebuildRoutes() {
        Topic<PeerRoute> updated = Topic.createRoot();
        peers.forEach((id, peer) -> peer.routes().forEach(route -> updated.append(route.topic())
            .subscribe0(new PeerRoute(id, route.sharedGroup()))));
        remoteRoutes = updated;
    }

    @Override
    public <T> Mono<Long> publish(String topic, T event) {
        return publish((CharSequence) topic, event);
    }

    @Override
    public <T> Mono<Long> publish(CharSequence topic, T event) {
        return publish(topic, () -> event);
    }

    @Override
    public <T> Mono<Long> publish(CharSequence topic, Supplier<T> event) {
        return Mono.deferContextual(context -> {
            String path = topic.toString();
            Map<String, Destination> destinations = destinations(path);
            if (destinations.isEmpty()) {
                return super.publish(topic, event);
            }
            T value = event.get();
            enqueue(path, value, context, destinations);
            return super.publish(topic, () -> value).map(count -> count + destinations.size());
        });
    }

    @Override
    public <T> Mono<Long> publish(String topic, Publisher<T> events) {
        return publish((CharSequence) topic, events);
    }

    @Override
    public <T> Mono<Long> publish(CharSequence topic, Publisher<T> events) {
        return Mono.deferContextual(context -> {
            String path = topic.toString();
            Map<String, Destination> destinations = destinations(path);
            List<SubscriptionInfo> local = subscribers(path, Feature.local);
            if (destinations.isEmpty() && local.isEmpty()) {
                return Mono.just(0L);
            }
            return Flux.from(events)
                .flatMap(value -> {
                    enqueue(path, value, context, destinations(path));
                    return super.publish(topic, () -> value);
                })
                .then(Mono.fromSupplier(() -> (long) destinations.size() + local.size()));
        });
    }

    private List<SubscriptionInfo> subscribers(String topic, Feature feature) {
        List<SubscriptionInfo> subscribers = new ArrayList<>();
        getSubscriptionTable().findTopic(topic, match -> {
            for (SubscriptionInfo info : match.getSubscribers()) {
                if (feature.in(info.getFeatures())) {
                    subscribers.add(info);
                }
            }
        }, () -> { });
        return subscribers;
    }

    private Map<String, Destination> destinations(String path) {
        Map<String, Destination> result = new HashMap<>();
        Map<String, Set<String>> shared = new HashMap<>();
        remoteRoutes.findTopic(path, match -> {
            for (PeerRoute route : match.getSubscribers()) {
                if (route.sharedGroup() == null) {
                    result.computeIfAbsent(route.nodeId(), id -> new Destination()).regular = true;
                } else {
                    shared.computeIfAbsent(route.sharedGroup(), group -> new HashSet<>()).add(route.nodeId());
                }
            }
        }, () -> { });
        if (!shared.isEmpty()) {
            for (SubscriptionInfo info : subscribers(path, Feature.local)) {
                if (Feature.shared.in(info.getFeatures())) {
                    shared.remove(info.getSubscriber());
                }
            }
            shared.forEach((group, nodes) -> nodes.stream()
                .max(Comparator.<String>comparingInt(id -> (path + '\0' + group + '\0' + id).hashCode())
                    .thenComparing(Comparator.naturalOrder()))
                .ifPresent(id -> result.computeIfAbsent(id, key -> new Destination()).groups.add(group)));
        }
        return result;
    }

    private void enqueue(String topic, Object value, ContextView context, Map<String, Destination> destinations) {
        if (destinations.isEmpty()) {
            return;
        }
        try {
            Map<String, Object> headers = TraceHolder.writeContextTo(context, new HashMap<>(), Map::put);
            byte[] bytes = EventPayloadCodec.encode(value, headers);
            if (bytes.length > MAX_FRAME_BYTES * 3 / 4) {
                reportDrop("encode oversized payload", null);
                return;
            }
            synchronized (outbound) {
                if (outbound.tryEmitNext(new Outbound(topic, bytes, destinations)).isFailure()) {
                    reportDrop("outbound queue", null);
                }
            }
        } catch (Exception error) {
            reportDrop("encode", error);
        }
    }

    private Mono<Void> send(Outbound work) {
        String eventId = UUID.randomUUID().toString();
        return Flux.fromIterable(work.destinations().entrySet())
            .flatMap(entry -> {
                Destination dest = entry.getValue();
                var frame = EventEnvelope.event(nodeId, eventId, work.topic(), work.payload(), dest.regular, dest.groups);
                return Mono.fromCallable(() -> WIRE.writeValueAsBytes(frame))
                    .flatMap(bytes -> broker.send(entry.getKey(), bytes))
                    .onErrorResume(error -> {
                        reportDrop("send to " + entry.getKey(), error);
                        return Mono.empty();
                    });
            }, 8)
            .then();
    }

    private void receive(byte[] bytes) {
        try {
            if (bytes.length > MAX_FRAME_BYTES) {
                reportDrop("receive oversized frame", null);
                return;
            }
            EventEnvelope event = WIRE.readValue(bytes, EventEnvelope.class);
            if (event.originNodeId() == null || event.originNodeId().isBlank() || nodeId.equals(event.originNodeId())) {
                return;
            }
            if (event.routes() != null) {
                receiveRoutes(event);
            } else if (event.topic() != null && event.payload() != null && event.sharedGroups() != null
                && event.eventId() != null && receivedEvents.asMap().putIfAbsent(event.eventId(), true) == null) {
                synchronized (inbound) {
                    if (inbound.tryEmitNext(event).isFailure()) {
                        reportDrop("inbound queue", null);
                    }
                }
            }
        } catch (Exception error) {
            reportDrop("decode frame", error);
        }
    }

    private Mono<Void> dispatch(EventEnvelope event) {
        return Mono.defer(() -> {
            List<SubscriptionInfo> candidates = new ArrayList<>();
            Set<String> groups = new HashSet<>();
            subscribers(event.topic(), Feature.broker).stream()
                .sorted(Comparator.comparingInt(SubscriptionInfo::getPriority).thenComparingLong(SubscriptionInfo::getId))
                .forEach(info -> {
                    boolean shared = Feature.shared.in(info.getFeatures());
                    if (shared ? event.sharedGroups().contains(info.getSubscriber()) && groups.add(info.getSubscriber())
                        : event.regular()) {
                        candidates.add(info);
                    }
                });
            if (candidates.isEmpty()) {
                return Mono.empty();
            }
            TopicPayload payload;
            try {
                payload = EventPayloadCodec.decode(event.topic(), event.payload());
            } catch (java.io.IOException error) {
                return Mono.error(error);
            }
            Map<Integer, List<SubscriptionInfo>> ordered = new TreeMap<>();
            Set<Object> handlers = new HashSet<>();
            candidates.forEach(info -> {
                if (handlers.add(info.getHandler())) {
                    ordered.computeIfAbsent(info.getPriority(), ignored -> new ArrayList<>()).add(info);
                }
            });
            return Flux.fromIterable(ordered.values())
                .concatMap(items -> Flux.fromIterable(items)
                    .flatMap(info -> Mono.defer(() -> info.getHandler().apply(info, payload))
                        .onErrorResume(error -> {
                            log.warn("Cluster event subscriber [{}] failed for topic [{}]",
                                info.getSubscriber(), event.topic(), error);
                            return Mono.empty();
                        })))
                .then()
                .contextWrite(TraceHolder.readToContext(Context.empty(), payload.getHeaders()));
        });
    }

    public long droppedEvents() {
        return dropped.get();
    }

    private void reportDrop(String stage, Throwable error) {
        long count = dropped.incrementAndGet();
        if ((count & (count - 1)) == 0) {
            log.warn("Dropped cluster event at {} (total {}): {}", stage, count,
                error == null ? "buffer or size limit reached" : error.toString());
        }
    }

    @Override
    public void shutdown() {
        connections.dispose();
        synchronized (inbound) {
            inbound.tryEmitComplete();
        }
        synchronized (outbound) {
            outbound.tryEmitComplete();
        }
        super.shutdown();
    }

    private record PeerRoute(String nodeId, String sharedGroup) {
    }

    private record PeerRoutes(long revision, long updated, List<EventRoute> routes) {
    }

    private record Outbound(String topic, byte[] payload, Map<String, Destination> destinations) {
    }

    private static final class Destination {
        private boolean regular;
        private final Set<String> groups = new HashSet<>();
    }
}
