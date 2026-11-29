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

import org.jetlinks.core.event.Subscription;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.ReactiveSubscription;
import org.springframework.data.redis.core.ReactiveRedisTemplate;
import org.springframework.data.redis.listener.Topic;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.Set;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RedisEventBrokerTest {
    @Test
    void sendsDataToNodeChannelAndKeepsAnnouncementSeparate() throws Exception {
        var pubsub = Sinks.many().multicast().<Message>directBestEffort();
        var redis = transport(pubsub);
        var first = new ClusterEventBus("a", new RedisEventBroker(redis, "demo", "a"));
        var second = new ClusterEventBus("b", new RedisEventBroker(redis, "demo", "b"));
        var received = new LinkedBlockingQueue<String>();
        var subscription = second.subscribe(Subscription.of("remote", "/redis/**", Subscription.Feature.justBroker),
            String.class).subscribe(received::add);
        try {
            await().atMost(Duration.ofSeconds(10)).until(() ->
                first.publish("/redis/check", "redis").block(Duration.ofSeconds(1)) == 1L);
            assertEquals("redis", received.poll(3, TimeUnit.SECONDS));
            assertNull(received.poll(250, TimeUnit.MILLISECONDS));
            verify(redis, atLeastOnce()).convertAndSend(eq("jetlinks:event:{demo}:routes"), any(byte[].class));
            verify(redis, times(1)).convertAndSend(eq("jetlinks:event:{demo}:node:Yg"), any(byte[].class));
            verify(redis, never()).convertAndSend(eq("jetlinks:event:{demo}:node:YQ"), any(byte[].class));
        } finally {
            subscription.dispose();
            first.shutdown();
            second.shutdown();
        }
    }

    @SuppressWarnings("unchecked")
    private ReactiveRedisTemplate<String, byte[]> transport(Sinks.Many<Message> pubsub) {
        ReactiveRedisTemplate<String, byte[]> template = mock(ReactiveRedisTemplate.class);
        when(template.listenTo(any(Topic[].class))).thenAnswer(call -> {
            String routes = ((Topic) call.getArgument(0)).getTopic();
            String events = ((Topic) call.getArgument(1)).getTopic();
            return pubsub.asFlux().filter(message -> Set.of(routes, events).contains(message.channel()));
        });
        when(template.convertAndSend(anyString(), any(byte[].class))).thenAnswer(call ->
            Mono.fromSupplier(() -> {
                synchronized (pubsub) {
                    pubsub.tryEmitNext(new Message(call.getArgument(0), call.getArgument(1)));
                }
                return 1L;
            }));
        return template;
    }

    private record Message(String channel, byte[] payload) implements ReactiveSubscription.Message<String, byte[]> {
        @Override
        public String getChannel() {
            return channel;
        }

        @Override
        public byte[] getMessage() {
            return payload;
        }
    }
}
