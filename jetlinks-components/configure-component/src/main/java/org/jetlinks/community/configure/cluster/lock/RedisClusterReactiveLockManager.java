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
package org.jetlinks.community.configure.cluster.lock;

import lombok.extern.slf4j.Slf4j;
import org.jetlinks.community.lock.ReactiveLock;
import org.jetlinks.community.lock.ReactiveLockManager;
import org.reactivestreams.Publisher;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeoutException;
import java.util.List;
import java.util.UUID;

@Slf4j
public final class RedisClusterReactiveLockManager implements ReactiveLockManager {
    private static final RedisScript<Long> RELEASE = RedisScript.of(
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) end return 0",
        Long.class);
    private static final RedisScript<Long> RENEW = RedisScript.of(
        "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('pexpire', KEYS[1], ARGV[2]) end return 0",
        Long.class);

    private final ReactiveStringRedisTemplate redis;
    private final String keyPrefix;
    private final Duration lease;
    private final Duration defaultWait;

    public RedisClusterReactiveLockManager(ReactiveStringRedisTemplate redis, String clusterName,
                                           Duration lease, Duration defaultWait) {
        this("jetlinks:lock:{" + clusterName + "}:", redis, lease, defaultWait);
    }

    public static RedisClusterReactiveLockManager clusterOperations(ReactiveStringRedisTemplate redis, String clusterName,
                                                                      Duration lease, Duration defaultWait) {
        return new RedisClusterReactiveLockManager("jetlinks:cluster:{" + clusterName + "}:", redis, lease, defaultWait);
    }

    private RedisClusterReactiveLockManager(String keyPrefix, ReactiveStringRedisTemplate redis,
                                            Duration lease, Duration defaultWait) {
        if (lease.toMillis() < 3 || defaultWait.isNegative() || defaultWait.isZero()) {
            throw new IllegalArgumentException("Cluster lock lease must be at least 3ms and wait-timeout must be positive");
        }
        this.redis = redis;
        this.keyPrefix = keyPrefix;
        this.lease = lease;
        this.defaultWait = defaultWait;
    }

    @Override
    public ReactiveLock getLock(String name) {
        return new RedisLock(keyPrefix + name);
    }

    private record LockContext(String key) {
    }

    private static final class AcquireTimeout extends TimeoutException {
        AcquireTimeout(String key) {
            super("Timed out acquiring " + key);
        }
    }

    private enum LeaseState {
        WAITING, HELD, CLOSED
    }

    private final class RedisLock implements ReactiveLock {
        private final String key;
        private final LockContext context;

        private RedisLock(String key) {
            this.key = key;
            this.context = new LockContext(key);
        }

        private final class LeaseOwner {
            private final String token = UUID.randomUUID().toString();
            private final AtomicReference<LeaseState> state = new AtomicReference<>(LeaseState.WAITING);

            private Mono<Boolean> acquire() {
                return Mono.defer(() -> redis.opsForValue().setIfAbsent(key, token, lease)
                    .timeout(defaultWait.plus(lease))
                    .doOnNext(acquired -> {
                        if (acquired && !state.compareAndSet(LeaseState.WAITING, LeaseState.HELD)) {
                            release(token).subscribe();
                        }
                    })
                    // Observe the issued SET even if the waiter times out or cancels.
                    .cache());
            }

            private Mono<Void> close() {
                return Mono.defer(() -> state.getAndSet(LeaseState.CLOSED) == LeaseState.HELD
                    ? release(token) : Mono.empty());
            }
        }

        private Mono<Void> release(String owner) {
            return redis.execute(RELEASE, List.of(key), List.of(owner))
                .then()
                .timeout(defaultWait)
                .onErrorResume(error -> {
                    log.warn("Could not release Redis lock [{}]: {}", key, error.toString());
                    return Mono.empty();
                });
        }

        private Mono<Void> renewWhileHeld(String owner) {
            return Flux.interval(lease.dividedBy(3))
                .onBackpressureDrop()
                .concatMap(tick -> redis.execute(RENEW, List.of(key), List.of(owner, Long.toString(lease.toMillis())))
                    .next()
                    .timeout(lease.dividedBy(3))
                    .filter(result -> result == 1)
                    .switchIfEmpty(Mono.error(() -> new IllegalStateException("Lost Redis lock " + key))), 0)
                .then();
        }

        private <T> Flux<T> execute(Publisher<T> job, Duration wait) {
            return Flux.deferContextual(ctx -> {
                if (ctx.hasKey(context)) {
                    return Flux.from(job);
                }
                return Flux.usingWhen(
                    Mono.fromSupplier(LeaseOwner::new),
                    owner -> owner.acquire()
                        .filter(Boolean::booleanValue)
                        .repeatWhenEmpty(retry -> retry.concatMap(tick ->
                            Mono.delay(Duration.ofMillis(ThreadLocalRandom.current().nextInt(20, 56)))))
                        .timeout(wait, Mono.error(() -> new AcquireTimeout(key)))
                        .thenMany(Flux.from(job)
                            .takeUntilOther(renewWhileHeld(owner.token))
                            .contextWrite(current -> current.put(context, true))),
                    LeaseOwner::close,
                    (owner, error) -> owner.close(),
                    LeaseOwner::close);
            });
        }

        @Override
        public <T> Mono<T> lock(Mono<T> job) {
            return lock(job, defaultWait);
        }

        @Override
        public <T> Mono<T> lock(Mono<T> job, Duration timeout) {
            return execute(job, timeout).singleOrEmpty();
        }

        @Override
        public <T> Mono<T> lock(Mono<T> job, Duration timeout, Mono<? extends T> fallback) {
            return lock(job, timeout).onErrorResume(AcquireTimeout.class, error -> fallback);
        }

        @Override
        public <T> Flux<T> lock(Flux<T> job) {
            return lock(job, defaultWait);
        }

        @Override
        public <T> Flux<T> lock(Flux<T> job, Duration timeout) {
            return execute(job, timeout);
        }

        @Override
        public <T> Flux<T> lock(Flux<T> job, Duration timeout, Flux<? extends T> fallback) {
            return lock(job, timeout).onErrorResume(AcquireTimeout.class, error -> fallback);
        }
    }
}
