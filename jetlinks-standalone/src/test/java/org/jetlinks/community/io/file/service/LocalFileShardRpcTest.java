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
package org.jetlinks.community.io.file.service;

import io.netty.buffer.Unpooled;
import org.jetlinks.community.io.file.FileProperties;
import org.jetlinks.community.io.file.info.ShardingUploadResult;
import org.jetlinks.core.rpc.RpcManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.core.ReactiveValueOperations;
import org.springframework.data.redis.core.script.RedisScript;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class LocalFileShardRpcTest {
    private static final Duration WAIT = Duration.ofSeconds(5);
    private final FileProperties properties = new FileProperties();
    private final RpcManager rpc = mock(RpcManager.class);
    @SuppressWarnings("unchecked")
    private final ReactiveRedisTemplate<String, String> redis = mock(ReactiveRedisTemplate.class);
    private LocalFileServiceProvider provider;

    @BeforeEach
    void setup(@TempDir Path root) {
        properties.setStorageBasePath(root.toString());
        provider = new LocalFileServiceProvider(rpc, properties, redis, true);
    }

    @Test
    void releasesHeaderAndQueuedDataWhenPreparationFails() throws Exception {
        var failure = new IllegalStateException("Redis rejected the shard");
        stubPreparation(Flux.error(failure));

        var header = provider.new ShardingUploader("session", "file", "shard.bin", 4, 0).encode();
        var data = Unpooled.buffer().writeInt(42);
        var input = Flux.just(header, data).publishOn(Schedulers.single(), 4);

        StepVerifier.create(provider.new ServiceImpl().write(input))
            .expectErrorMatches(error -> error == failure).verify(WAIT);
        await().atMost(WAIT).until(() -> header.refCnt() == 0 && data.refCnt() == 0);
    }

    @Test
    void releasesHeaderAndQueuedDataWhenCancelledDuringPreparation() throws Exception {
        var preparing = new CountDownLatch(1);
        stubPreparation(Flux.defer(() -> {
            preparing.countDown();
            return Flux.never();
        }));

        var header = provider.new ShardingUploader("session", "file", "shard.bin", 4, 0).encode();
        var data = Unpooled.buffer().writeInt(42);
        var input = Flux.just(header, data).publishOn(Schedulers.single(), 4);

        StepVerifier.create(provider.new ServiceImpl().write(input))
            .then(() -> await().atMost(WAIT).until(() -> preparing.getCount() == 0))
            .thenCancel().verify(WAIT);
        await().atMost(WAIT).until(() -> header.refCnt() == 0 && data.refCnt() == 0);
    }

    @Test
    void releasesHeaderWhenInputCompletesBeforeAsyncPreparationFails() throws Exception {
        var result = Sinks.<String>one();
        stubPreparation(result.asMono().flux());
        var header = provider.new ShardingUploader("session", "file", "shard.bin", 0, 0).encode();

        StepVerifier.create(provider.new ServiceImpl().write(Flux.just(header)))
            .then(() -> result.tryEmitError(new IllegalStateException("Redis unavailable")))
            .expectError(IllegalStateException.class).verify(WAIT);
        assertEquals(0, header.refCnt());
    }

    @SuppressWarnings("unchecked")
    private void stubPreparation(Flux<String> result) {
        when(redis.execute(any(RedisScript.class), anyList(), anyList())).thenReturn(result);
    }

    @Test
    @SuppressWarnings("unchecked")
    void timesOutForwardingToAnUnresponsiveOwner() {
        var remote = mock(LocalFileServiceProvider.Service.class);
        ReactiveValueOperations<String, String> values = mock(ReactiveValueOperations.class);
        when(redis.opsForValue()).thenReturn(values);
        when(values.setIfAbsent(anyString(), eq("local"), any(Duration.class))).thenReturn(Mono.just(false));
        when(values.get(anyString())).thenReturn(Mono.just("owner"));
        when(rpc.currentServerId()).thenReturn("local");
        when(rpc.getService("owner", LocalFileServiceProvider.Service.class)).thenReturn(Mono.just(remote));

        var cancelled = new CountDownLatch(1);
        when(remote.write(any())).thenReturn(Flux.<ShardingUploadResult>never().doOnCancel(cancelled::countDown));
        properties.setShardingTimeout(Duration.ofSeconds(3));
        StepVerifier.withVirtualTime(() -> provider.saveFile("session", "file", "shard.bin", 4, 0, Flux.empty()))
            .expectSubscription()
            .thenAwait(properties.getShardingTimeout())
            .expectError(TimeoutException.class).verify(WAIT);
        assertEquals(0, cancelled.getCount());
    }
}
