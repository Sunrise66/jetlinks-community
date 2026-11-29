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

import io.scalecube.cluster.membership.SeedSync;
import io.scalecube.cluster.transport.api.Transport;
import io.scalecube.net.Address;
import lombok.extern.slf4j.Slf4j;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;

@Slf4j
public final class SeedReconciliation implements AutoCloseable {
    private final ConfiguredSeedDiscovery discovery;
    private final Disposable.Composite subscriptions = Disposables.composite();

    public SeedReconciliation(ConfiguredSeedDiscovery discovery, ExtendedCluster cluster, Transport transport, Duration interval) {
        this.discovery = discovery;
        Address self = cluster.member().address();
        if (discovery.usesRedis()) {
            subscriptions.add(Flux.interval(Duration.ZERO, discovery.renewalInterval())
                .onBackpressureDrop()
                .concatMap(tick -> discovery.registerSelf(self)
                    .onErrorResume(error -> {
                        log.warn("Could not renew cluster seed lease: {}", error.toString());
                        return Mono.empty();
                    }), 0)
                .subscribe());
        } else {
            discovery.registerSelf(self).subscribe();
        }
        subscriptions.add(Flux.interval(interval)
            .onBackpressureDrop()
            .concatMap(tick -> discovery.discoverSeeds()
                .flatMapMany(Flux::fromIterable)
                .filter(address -> cluster.member(address).isEmpty())
                .flatMap(address -> transport.send(address, SeedSync.request(cluster.member()))
                    .timeout(Duration.ofSeconds(3))
                    .onErrorResume(error -> {
                        log.debug("Could not synchronize cluster seed [{}]: {}", address, error.toString());
                        return Mono.empty();
                    }), 8)
                .then(), 0)
            .subscribe());
    }

    @Override
    public void close() {
        subscriptions.dispose();
        try {
            discovery.unregisterSelf().block(Duration.ofSeconds(4));
        } catch (RuntimeException error) {
            log.warn("Could not unregister cluster seed: {}", error.toString());
        }
    }
}
