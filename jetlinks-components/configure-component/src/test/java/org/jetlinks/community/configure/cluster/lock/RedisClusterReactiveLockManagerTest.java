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

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.List;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RedisClusterReactiveLockManagerTest {
    @Test
    void excludesTwoManagersAndReleasesAfterErrorAndCancellation() {
        var redis = mockRedis();
        Duration lease = Duration.ofSeconds(2);
        var first = new RedisClusterReactiveLockManager(redis, "demo", lease, Duration.ofSeconds(1)).getLock("alarm");
        var second = new RedisClusterReactiveLockManager(redis, "demo", lease, Duration.ofSeconds(1)).getLock("alarm");
        AtomicInteger active = new AtomicInteger();
        var job = Mono.defer(() -> {
            assertEquals(1, active.incrementAndGet());
            return Mono.delay(Duration.ofMillis(125)).doOnNext(tick -> active.decrementAndGet());
        });
        StepVerifier.create(Flux.merge(first.lock(job), second.lock(job)))
            .expectNextCount(2)
            .expectComplete()
            .verify(Duration.ofSeconds(4));

        StepVerifier.create(first.lock(Mono.error(new IllegalArgumentException("failed"))))
            .expectErrorMessage("failed")
            .verify(Duration.ofSeconds(2));
        StepVerifier.create(second.lock(Mono.just("acquired")))
            .expectNext("acquired").verifyComplete();

        AtomicInteger entered = new AtomicInteger();
        var holding = first.lock(Flux.<Long>never().doOnSubscribe(ignore -> entered.incrementAndGet())).subscribe();
        try {
            await().atMost(Duration.ofSeconds(2)).untilAtomic(entered, org.hamcrest.Matchers.is(1));
            StepVerifier.create(second.lock(Mono.just("unexpected"), Duration.ofMillis(80)))
                .expectError(TimeoutException.class)
                .verify();
            StepVerifier.create(second.lock(Mono.just("unexpected"), Duration.ofMillis(80), Mono.just("fallback")))
                .expectNext("fallback").verifyComplete();
        } finally {
            holding.dispose();
        }
        StepVerifier.create(second.lock(Mono.just("released").flatMap(value -> second.lock(Mono.just(value)))))
            .expectNext("released").verifyComplete();
        verify(redis.opsForValue(), atLeastOnce()).setIfAbsent(eq("jetlinks:lock:{demo}:alarm"), anyString(), eq(lease));
    }

    @Test
    void acquireTimeoutOnlyReleasesIfAnInFlightSetEventuallySucceeds() {
        var redis = mockRedis();
        var lock = new RedisClusterReactiveLockManager(redis, "demo", Duration.ofSeconds(2), Duration.ofSeconds(1))
            .getLock("alarm");
        var values = redis.opsForValue();
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(Mono.just(false));

        StepVerifier.create(lock.lock(Mono.just("unexpected"), Duration.ofMillis(75)))
            .expectError(TimeoutException.class).verify(Duration.ofSeconds(2));
        verify(redis, never()).execute(any(RedisScript.class), anyList(), anyList());

        var delayedSet = Sinks.<Boolean>one();
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class))).thenReturn(delayedSet.asMono());
        StepVerifier.create(lock.lock(Mono.just("unexpected"), Duration.ofMillis(75)))
            .expectError(TimeoutException.class).verify(Duration.ofSeconds(2));
        verify(redis, never()).execute(any(RedisScript.class), anyList(), anyList());

        assertEquals(Sinks.EmitResult.OK, delayedSet.tryEmitValue(true));
        await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
            verify(redis).execute(any(RedisScript.class), eq(List.of("jetlinks:lock:{demo}:alarm")), anyList()));
    }

    @SuppressWarnings("unchecked")
    private static ReactiveStringRedisTemplate mockRedis() {
        var leases = new ConcurrentHashMap<String, String>();
        var redis = mock(ReactiveStringRedisTemplate.class);
        var values = mock(ReactiveValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(values.setIfAbsent(anyString(), anyString(), any(Duration.class)))
            .thenAnswer(call -> Mono.fromSupplier(() -> leases.putIfAbsent(call.getArgument(0), call.getArgument(1)) == null));
        when(redis.execute(any(RedisScript.class), anyList(), anyList())).thenAnswer(call -> {
            List<String> keys = call.getArgument(1);
            List<String> args = call.getArgument(2);
            return Mono.fromSupplier(() -> args.size() == 1
                ? (leases.remove(keys.get(0), args.get(0)) ? 1L : 0L)
                : (args.get(0).equals(leases.get(keys.get(0))) ? 1L : 0L)).flux();
        });
        return redis;
    }
}
