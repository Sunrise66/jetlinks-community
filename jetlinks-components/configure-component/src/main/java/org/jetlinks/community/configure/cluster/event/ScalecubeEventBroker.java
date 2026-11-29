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

import io.scalecube.cluster.Member;
import io.scalecube.services.annotations.Service;
import io.scalecube.services.annotations.ServiceMethod;
import org.jetlinks.core.rpc.ServiceEvent;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.function.Consumer;

public final class ScalecubeEventBroker implements ClusterEventBroker {
    private final EventBrokerContext context;

    public ScalecubeEventBroker(EventBrokerContext context) {
        this.context = context;
    }

    @Service("jetlinks.community.cluster.events.v1")
    public interface Receiver {
        @ServiceMethod
        Mono<Void> receive(byte[] frame);
    }

    @Override
    public Disposable listen(Consumer<byte[]> receiver) {
        Receiver service = frame -> Mono.fromRunnable(() -> receiver.accept(frame));
        return context.rpc().registerService(service);
    }

    @Override
    public Mono<Void> announce(byte[] snapshot) {
        return Flux.fromIterable(context.cluster().otherMembers())
            .filter(member -> member.alias() != null)
            .flatMap(member -> send(member.alias(), snapshot).onErrorResume(error -> Mono.empty()), 16)
            .then();
    }

    @Override
    public Mono<Void> send(String nodeId, byte[] frame) {
        return context.rpc().getService(nodeId, Receiver.class)
            .switchIfEmpty(Mono.error(() -> new IllegalStateException("No event service on node " + nodeId)))
            .flatMap(service -> service.receive(frame))
            .timeout(Duration.ofSeconds(3));
    }

    @Override
    public Flux<String> joinedNodes() {
        return context.rpc().listen(Receiver.class)
            .filter(event -> event.getType() == ServiceEvent.Type.added)
            .map(ServiceEvent::getServerNodeId);
    }

    @Override
    public Flux<String> departedNodes() {
        return context.cluster().listenMembership()
            .filter(event -> event.isRemoved() || event.isLeaving())
            .map(event -> event.member())
            .filter(member -> member.alias() != null)
            .map(Member::alias);
    }
}
