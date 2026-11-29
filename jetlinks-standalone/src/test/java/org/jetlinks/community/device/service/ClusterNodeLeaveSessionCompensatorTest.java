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
package org.jetlinks.community.device.service;

import io.scalecube.cluster.Member;
import io.scalecube.cluster.membership.MembershipEvent;
import io.scalecube.net.Address;
import org.jetlinks.community.configure.cluster.ClusterProperties;
import org.jetlinks.community.configure.device.PersistenceDeviceSessionManager;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.scheduler.VirtualTimeScheduler;

import java.time.Duration;

import static org.mockito.Mockito.*;

class ClusterNodeLeaveSessionCompensatorTest {
    private final ExtendedCluster cluster = mock(ExtendedCluster.class);
    private final PersistenceDeviceSessionManager sessions = mock(PersistenceDeviceSessionManager.class);
    private final ReactiveRedisConnectionFactory redis = mock(ReactiveRedisConnectionFactory.class);
    private final ClusterProperties properties = new ClusterProperties();
    private final ClusterNodeLeaveSessionCompensator compensator =
        new ClusterNodeLeaveSessionCompensator(cluster, null, sessions, null, redis, properties);

    @Test
    void compensatesLostSessionAndLeavesDeviceThatReconnectedDuringCheckOnline() {
        var lost = device("lost");
        when(lost.getConfig(DeviceConfigKey.connectionServerId)).thenReturn(Mono.just("departed"));
        when(sessions.emitLostSession(lost, 42L)).thenReturn(Mono.empty());
        compensator.verifyOffline("departed", lost).block(Duration.ofSeconds(1));
        verify(sessions).emitLostSession(lost, 42L);

        var reconnected = device("reconnected");
        when(reconnected.getConfig(DeviceConfigKey.connectionServerId))
            .thenReturn(Mono.just("departed"), Mono.just("survivor"));
        compensator.verifyOffline("departed", reconnected).block(Duration.ofSeconds(1));
        verify(reconnected).checkState();
        verify(sessions, never()).emitLostSession(eq(reconnected), anyLong());
    }

    @Test
    void rejoiningBeforeGraceExpiresCancelsCompensation() {
        var events = Sinks.many().multicast().directBestEffort();
        when(cluster.listenMembership()).thenReturn(events.asFlux().cast(MembershipEvent.class));
        var oldMember = new Member("incarnation-1", "restart", Address.create("127.0.0.1", 7001), "test");
        var restarted = new Member("incarnation-2", "restart", Address.create("127.0.0.1", 7001), "test");
        var clock = VirtualTimeScheduler.getOrSet();
        try {
            compensator.start();
            events.emitNext(MembershipEvent.createRemoved(oldMember, null, 0), Sinks.EmitFailureHandler.FAIL_FAST);
            clock.advanceTimeBy(properties.getSession().getOfflineCompensation().getGracePeriod().dividedBy(2));
            events.emitNext(MembershipEvent.createAdded(restarted, null, 1), Sinks.EmitFailureHandler.FAIL_FAST);
            clock.advanceTimeBy(properties.getSession().getOfflineCompensation().getGracePeriod());
            verifyNoInteractions(redis, sessions);
        } finally {
            compensator.stop();
            VirtualTimeScheduler.reset();
        }
    }

    private DeviceOperator device(String name) {
        var device = mock(DeviceOperator.class);
        when(device.getDeviceId()).thenReturn(name);
        when(device.getOnlineTime()).thenReturn(Mono.just(42L));
        when(device.checkState()).thenReturn(Mono.just(DeviceState.offline));
        when(sessions.isAlive(name)).thenReturn(Mono.just(false));
        return device;
    }
}
