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

import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.ReactiveSubscription;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.RedisSerializer;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.function.Consumer;

@Slf4j
public final class RedisEventBroker implements ClusterEventBroker {
    private final ReactiveRedisTemplate<String, byte[]> redis;
    private final String prefix;
    private final String nodeId;

    public RedisEventBroker(EventBrokerContext context) {
        this(new ReactiveRedisTemplate<>(context.redis(),
            RedisSerializationContext.<String, byte[]>newSerializationContext(RedisSerializer.string())
                .value(RedisSerializer.byteArray()).build()), context.clusterName(), context.nodeId());
    }

    RedisEventBroker(ReactiveRedisTemplate<String, byte[]> redis, String clusterName, String nodeId) {
        this.redis = redis;
        this.prefix = "jetlinks:event:{" + clusterName + "}:";
        this.nodeId = nodeId;
    }

    @Override
    public Disposable listen(Consumer<byte[]> receiver) {
        return redis.listenTo(ChannelTopic.of(prefix + "routes"), ChannelTopic.of(channel(nodeId)))
            .map(ReactiveSubscription.Message::getMessage)
            .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(1)).maxBackoff(Duration.ofSeconds(15))
                .doBeforeRetry(signal -> log.warn("Redis event subscription failed: {}", signal.failure().toString())))
            .subscribe(receiver);
    }

    @Override
    public Mono<Void> announce(byte[] snapshot) {
        return redis.convertAndSend(prefix + "routes", snapshot).timeout(Duration.ofSeconds(3)).then();
    }

    @Override
    public Mono<Void> send(String nodeId, byte[] frame) {
        return redis.convertAndSend(channel(nodeId), frame).timeout(Duration.ofSeconds(3)).then();
    }

    private String channel(String node) {
        return prefix + "node:" + Base64.getUrlEncoder().withoutPadding().encodeToString(node.getBytes(StandardCharsets.UTF_8));
    }
}
