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
package org.jetlinks.community.network.resource.cluster;

import io.scalecube.services.annotations.Service;
import io.scalecube.services.annotations.ServiceMethod;
import lombok.extern.slf4j.Slf4j;
import org.jetlinks.community.network.resource.NetworkResource;
import org.jetlinks.community.network.resource.NetworkResourceUser;
import org.jetlinks.core.rpc.RpcManager;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;

import javax.annotation.PreDestroy;
import java.time.Duration;
import java.util.List;

@Slf4j
public final class ClusterNetworkResourceManager extends DefaultNetworkResourceManager {
    private final RpcManager rpc;
    private final String nodeId;
    private final Disposable registration;

    public ClusterNetworkResourceManager(NetworkResourceProperties properties,
                                         List<NetworkResourceUser> resourceUsers, RpcManager rpc) {
        super(properties, resourceUsers);
        this.rpc = rpc;
        nodeId = rpc.currentServerId();
        registration = rpc.registerService((NetworkResourceRpcService) this::getCurrentAliveResources);
    }

    @Override
    public Flux<NetworkResource> getCurrentAliveResources() {
        return super.getAliveResources().doOnNext(resource -> resource.setClusterNodeId(nodeId));
    }

    @Override
    public Flux<NetworkResource> getAliveResources() {
        return Flux.merge(getCurrentAliveResources(), rpc.getServices(NetworkResourceRpcService.class)
            .filter(service -> !nodeId.equals(service.serverNodeId()))
            .flatMap(service -> service.service().getLocalAliveResources()
                .collectList().timeout(Duration.ofSeconds(3)).flatMapIterable(resources -> resources)
                .onErrorResume(error -> {
                    log.warn("Could not read network resources from [{}]", service.serverNodeId(), error);
                    return Flux.empty();
                }), 8));
    }

    @PreDestroy
    public void shutdown() {
        registration.dispose();
    }

    @Service
    public interface NetworkResourceRpcService {
        @ServiceMethod
        Flux<NetworkResource> getLocalAliveResources();
    }
}
