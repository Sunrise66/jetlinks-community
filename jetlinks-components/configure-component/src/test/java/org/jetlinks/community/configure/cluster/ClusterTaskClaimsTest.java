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
package org.jetlinks.community.configure.cluster;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.ReactiveRedisConnection;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.connection.ReactiveStringCommands;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ClusterTaskClaimsTest {
    @Test
    void unresponsiveRedisClaimTimesOut() {
        var factory = mock(ReactiveRedisConnectionFactory.class);
        var connection = mock(ReactiveRedisConnection.class);
        var strings = mock(ReactiveStringCommands.class);
        when(factory.getReactiveConnection()).thenReturn(connection);
        when(connection.stringCommands()).thenReturn(strings);
        when(connection.closeLater()).thenReturn(Mono.empty());
        when(strings.set(any(ByteBuffer.class), any(ByteBuffer.class), any(), any())).thenReturn(Mono.never());
        var claims = new ClusterConfiguration.ClusterConcurrencyConfiguration().clusterTaskClaims(new ClusterProperties(), factory);

        StepVerifier.withVirtualTime(() -> claims.claim("test", 1, Duration.ofSeconds(30)))
            .expectSubscription()
            .expectNoEvent(Duration.ofSeconds(2))
            .thenAwait(Duration.ofSeconds(1))
            .expectError(TimeoutException.class)
            .verify(Duration.ofSeconds(2));
        verify(strings).set(any(ByteBuffer.class), any(ByteBuffer.class), any(), any());
    }
}
