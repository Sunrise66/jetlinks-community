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
import lombok.extern.slf4j.Slf4j;
import org.jetlinks.community.configure.cluster.ClusterProperties;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

@Slf4j
public final class ConfiguredSeedDiscovery implements ClusterSeedDiscovery {
    private final ClusterProperties properties;
    private final String type;
    private final ReactiveStringRedisTemplate redis;
    private final String index;
    private final String registration;
    private final Duration ttl;
    private final String serviceName;
    private final int dnsPort;
    private volatile Address self;

    public ConfiguredSeedDiscovery(ClusterProperties properties, ReactiveRedisConnectionFactory connectionFactory) {
        this(properties, "redis".equals(properties.discoveryType()) || "composite".equals(properties.discoveryType())
            ? new ReactiveStringRedisTemplate(connectionFactory) : null);
    }

    ConfiguredSeedDiscovery(ClusterProperties properties, ReactiveStringRedisTemplate redis) {
        this.properties = properties;
        type = properties.discoveryType();
        if (!List.of("static", "redis", "k8s-dns", "composite").contains(type)) {
            throw new IllegalArgumentException("Unknown jetlinks.cluster.discovery.type: " + type);
        }
        var discovery = properties.getDiscovery();
        ttl = discovery.getRedis().getTtl();
        this.redis = redis;
        index = "jetlinks:cluster:{" + properties.getName() + "}:seeds";
        registration = index + ":" + properties.getId() + ":" + UUID.randomUUID();
        serviceName = discovery.getK8sDns().getServiceName();
        dnsPort = discovery.getK8sDns().getPort() == 0 ? properties.getPort() : discovery.getK8sDns().getPort();
        if ("k8s-dns".equals(type) && !StringUtils.hasText(serviceName)) {
            throw new IllegalArgumentException("jetlinks.cluster.discovery.k8s-dns.service-name is required");
        }
        if (usesDns() && (dnsPort <= 0 || dnsPort > 65535)) {
            throw new IllegalArgumentException("K8s DNS discovery requires a fixed Gossip port");
        }
        if (redis != null && ttl.toMillis() < 3) {
            throw new IllegalArgumentException("Redis seed TTL must be at least 3ms");
        }
    }

    public boolean usesRedis() {
        return "redis".equals(type) || "composite".equals(type);
    }

    public Duration renewalInterval() {
        return ttl.dividedBy(3);
    }

    private boolean usesDns() {
        return ("k8s-dns".equals(type) || "composite".equals(type)) && StringUtils.hasText(serviceName);
    }

    public Mono<List<Address>> initialSeeds() {
        return discover(true);
    }

    @Override
    public Mono<List<Address>> discoverSeeds() {
        return discover(false);
    }

    private Mono<List<Address>> discover(boolean initial) {
        Flux<Address> fixed = ("static".equals(type) || "composite".equals(type))
            ? Flux.fromStream(() -> properties.getSeeds().stream().filter(StringUtils::hasText).map(String::trim))
                .map(Address::from)
            : Flux.empty();
        Flux<Address> dns = usesDns() ? resolveDns(initial) : Flux.empty();
        Flux<Address> registered = redis == null ? Flux.empty() : redisSeeds();
        return Flux.merge(fixed, dns, registered)
            .filter(address -> !address.equals(self))
            .distinct()
            .collectList();
    }

    private Flux<Address> resolveDns(boolean initial) {
        Mono<InetAddress[]> lookup = Mono.fromCallable(() -> InetAddress.getAllByName(serviceName))
            .subscribeOn(Schedulers.boundedElastic());
        if (initial) {
            lookup = lookup.retryWhen(Retry.fixedDelay(4, Duration.ofSeconds(2))
                .filter(UnknownHostException.class::isInstance));
        }
        return lookup
            .flatMapMany(addresses -> Flux.fromStream(Arrays.stream(addresses)))
            .map(address -> Address.create(address.getHostAddress(), dnsPort))
            .onErrorResume(error -> {
                log.warn("Could not discover cluster seeds using DNS [{}]: {}", serviceName, error.toString());
                return Flux.empty();
            });
    }

    private Flux<Address> redisSeeds() {
        return Flux.defer(() -> {
            double now = System.currentTimeMillis();
            var scores = redis.opsForZSet();
            return scores.removeRangeByScore(index, Range.leftUnbounded(Range.Bound.exclusive(now)))
                .thenMany(scores.rangeByScore(index, Range.rightUnbounded(Range.Bound.inclusive(now))))
                .filter(key -> !registration.equals(key))
                .flatMap(key -> redis.opsForValue().get(key).map(Address::from), 16);
        }).timeout(Duration.ofSeconds(3)).onErrorResume(error -> {
            log.warn("Could not discover cluster seeds using Redis: {}", error.toString());
            return Flux.empty();
        });
    }

    @Override
    public Mono<Void> registerSelf(Address address) {
        self = address;
        if (redis == null) {
            return Mono.empty();
        }
        return Mono.defer(() -> redis.opsForValue()
            .set(registration, address.toString(), ttl)
            .then(redis.opsForZSet().add(index, registration, System.currentTimeMillis() + ttl.toMillis()))
            .then())
            .timeout(Duration.ofSeconds(3));
    }

    @Override
    public Mono<Void> unregisterSelf() {
        return redis == null ? Mono.empty() : redis.delete(registration)
            .then(redis.opsForZSet().remove(index, registration))
            .then()
            .timeout(Duration.ofSeconds(3));
    }
}
