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
package org.jetlinks.community.standalone.health;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ValidationDepth;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import org.jetlinks.supports.scalecube.rpc.ScalecubeRpcManager;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.ReactiveHealthIndicator;
import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.core.env.Environment;
import org.springframework.data.redis.connection.ReactiveRedisConnection;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Component("clusterReadiness")
public final class ClusterReadinessHealthIndicator implements ReactiveHealthIndicator {
    private final ApplicationAvailability availability;
    private final ConnectionFactory database;
    private final ReactiveRedisConnectionFactory redis;
    private final ObjectProvider<ExtendedCluster> cluster;
    private final ObjectProvider<ScalecubeRpcManager> rpc;
    private final boolean clustered;

    public ClusterReadinessHealthIndicator(ApplicationAvailability availability, ConnectionFactory database,
                                           ReactiveRedisConnectionFactory redis, ObjectProvider<ExtendedCluster> cluster,
                                           ObjectProvider<ScalecubeRpcManager> rpc, Environment environment) {
        this.availability = availability;
        this.database = database;
        this.redis = redis;
        this.cluster = cluster;
        this.rpc = rpc;
        clustered = environment.getProperty("jetlinks.cluster.enabled", Boolean.class, false);
    }

    @Override
    public Mono<Health> health() {
        return Mono.defer(() -> {
            if (availability.getReadinessState() != ReadinessState.ACCEPTING_TRAFFIC || !clusterReady()) {
                return Mono.just(Health.outOfService().build());
            }
            Mono<Boolean> dbOk = Mono.usingWhen(Mono.from(database.create()),
                connection -> Mono.from(connection.validate(ValidationDepth.REMOTE)), Connection::close);
            Mono<Boolean> redisOk = Mono.usingWhen(Mono.fromSupplier(redis::getReactiveConnection),
                connection -> connection.ping().map("PONG"::equalsIgnoreCase), ReactiveRedisConnection::closeLater);
            return Mono.zip(dbOk, redisOk, (db, redis) -> db && redis)
                .timeout(Duration.ofSeconds(3))
                .map(ok -> ok ? Health.up().build() : Health.down().build())
                .defaultIfEmpty(Health.down().build())
                .onErrorReturn(Health.down().build());
        });
    }

    private boolean clusterReady() {
        if (!clustered) {
            return true;
        }
        var members = cluster.getIfAvailable();
        var rpcManager = rpc.getIfAvailable();
        return members != null && !members.isShutdown() && members.member() != null
            && rpcManager != null && !rpcManager.isShutdown();
    }
}
