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

import lombok.extern.slf4j.Slf4j;
import org.hswebframework.web.crud.utils.TransactionUtils;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.core.event.Subscription;
import org.springframework.transaction.reactive.TransactionSynchronization;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Mono;

import java.util.function.BiFunction;

@Slf4j
public final class ClusterChanges {
    private ClusterChanges() {
    }

    public static Mono<Void> publish(EventBus bus, String topic, String id) {
        if (bus == null) {
            return Mono.empty();
        }
        return TransactionUtils.registerSynchronization(new TransactionSynchronization() {
            @Override
            public Mono<Void> afterCommit() {
                return bus.publish(topic, id).then().onErrorResume(error -> {
                    log.warn("Could not publish cluster change [{}] for [{}]", topic, id, error);
                    return Mono.empty();
                });
            }
        }, TransactionSynchronization::afterCommit);
    }

    public static Disposable listen(EventBus bus, String prefix, BiFunction<String, String, Mono<Void>> handler) {
        if (bus == null) {
            return Disposables.disposed();
        }
        return bus.subscribe(Subscription.builder().subscriberId(prefix).topics(prefix + "/*").justBroker().build(),
            payload -> Mono.defer(() -> handler.apply(payload.getTopic().substring(prefix.length() + 1),
                                                       payload.decode(String.class)))
                .onErrorResume(error -> {
                    log.warn("Could not apply cluster change [{}]", payload.getTopic(), error);
                    return Mono.empty();
                }));
    }
}
