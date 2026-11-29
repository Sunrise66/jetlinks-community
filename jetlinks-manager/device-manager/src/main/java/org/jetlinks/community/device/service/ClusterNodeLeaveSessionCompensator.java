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
import lombok.extern.slf4j.Slf4j;
import org.hswebframework.ezorm.rdb.mapping.ReactiveRepository;
import org.jetlinks.community.configure.cluster.ClusterProperties;
import org.jetlinks.community.configure.cluster.lock.RedisClusterReactiveLockManager;
import org.jetlinks.community.configure.device.PersistenceDeviceSessionManager;
import org.jetlinks.community.device.entity.DeviceInstanceEntity;
import org.jetlinks.core.device.DeviceConfigKey;
import org.jetlinks.core.device.DeviceOperator;
import org.jetlinks.core.device.DeviceRegistry;
import org.jetlinks.core.device.DeviceState;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.time.Duration;

@Slf4j
@Component
@ConditionalOnExpression("${jetlinks.cluster.enabled:false} && ${jetlinks.cluster.session.offline-compensation.enabled:true}")
public final class ClusterNodeLeaveSessionCompensator {
    private final ExtendedCluster cluster;
    private final DeviceRegistry registry;
    private final PersistenceDeviceSessionManager sessions;
    private final ReactiveRepository<DeviceInstanceEntity, String> devices;
    private final ReactiveStringRedisTemplate redis;
    private final RedisClusterReactiveLockManager locks;
    private final ClusterProperties.OfflineCompensation configuration;
    private final String donePrefix;
    private Disposable membership;

    public ClusterNodeLeaveSessionCompensator(ExtendedCluster cluster, DeviceRegistry registry,
                                             PersistenceDeviceSessionManager sessions,
                                             ReactiveRepository<DeviceInstanceEntity, String> devices,
                                             ReactiveRedisConnectionFactory redis, ClusterProperties properties) {
        this.cluster = cluster;
        this.registry = registry;
        this.sessions = sessions;
        this.devices = devices;
        this.redis = new ReactiveStringRedisTemplate(redis);
        configuration = properties.getSession().getOfflineCompensation();
        this.locks = RedisClusterReactiveLockManager.clusterOperations(this.redis, properties.getName(),
            properties.getLock().getLeaseTime(), Duration.ofMinutes(2));
        this.donePrefix = "jetlinks:cluster:{" + properties.getName() + "}:session-compensate-done:";
    }

    @PostConstruct
    public void start() {
        if (configuration.getScanBatchSize() < 1 || configuration.getGracePeriod().isNegative()) {
            throw new IllegalArgumentException("Invalid offline session compensation configuration");
        }
        membership = cluster.listenMembership()
            .filter(MembershipEvent::isRemoved)
            .map(MembershipEvent::member)
            .filter(member -> member.alias() != null)
            .flatMap(node -> Mono.delay(configuration.getGracePeriod())
                .takeUntilOther(cluster.listenMembership()
                    .filter(event -> event.isAdded() && node.alias().equals(event.member().alias())).next())
                .flatMap(tick -> compensate(node))
                .onErrorResume(error -> {
                    log.warn("Could not compensate device sessions for departed node [{}]", node.alias(), error);
                    return Mono.empty();
                }), 16)
            .subscribe();
    }

    @PreDestroy
    public void stop() {
        if (membership != null) {
            membership.dispose();
        }
    }

    private Mono<Void> compensate(Member node) {
        return locks.getLock("session-compensate:" + node.alias()).lock(Mono.defer(() -> {
            String done = donePrefix + node.id();
            if (cluster.members().stream().anyMatch(member -> node.alias().equals(member.alias()))) {
                return Mono.empty();
            }
            return redis.hasKey(done).flatMap(completed -> completed ? Mono.empty()
                : scan(node.alias()).then(redis.opsForValue().set(done, "1", Duration.ofHours(1))).then());
        }));
    }

    private Mono<Void> scan(String departed) {
        return devices.createQuery().select(DeviceInstanceEntity::getId)
            .where(DeviceInstanceEntity::getState, org.jetlinks.community.device.enums.DeviceState.online).fetch()
            .buffer(configuration.getScanBatchSize())
            .concatMap(page -> reactor.core.publisher.Flux.fromIterable(page)
                .flatMap(entity -> registry.getDevice(entity.getId())
                    .flatMap(device -> verifyOffline(departed, device))
                    .onErrorResume(error -> {
                        log.warn("Could not check device [{}] after node departure", entity.getId(), error);
                        return Mono.empty();
                    }), 8))
            .then();
    }

    Mono<Void> verifyOffline(String departed, DeviceOperator device) {
        return device.getConfig(DeviceConfigKey.connectionServerId).filter(departed::equals)
            .filterWhen(ignored -> sessions.isAlive(device.getDeviceId()).map(alive -> !alive))
            .flatMap(ignored -> device.checkState())
            .filter(state -> state == DeviceState.offline)
            .filterWhen(ignored -> device.getConfig(DeviceConfigKey.connectionServerId).map(departed::equals))
            .filterWhen(ignored -> sessions.isAlive(device.getDeviceId()).map(alive -> !alive))
            .flatMap(ignored -> device.getOnlineTime().defaultIfEmpty(0L))
            .flatMap(time -> sessions.emitLostSession(device, time));
    }
}
