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
package org.jetlinks.community.gateway.supports;

import org.jetlinks.community.configure.cluster.Cluster;
import org.jetlinks.community.configure.cluster.ClusterChanges;
import org.jetlinks.community.gateway.DeviceGatewayRoleFilter;
import org.jetlinks.core.event.EventBus;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.util.function.Supplier;

public final class ClusterDeviceGatewayManager extends DefaultDeviceGatewayManager {
    private static final String TOPIC = "/_sys/device-gateway";

    private final EventBus events;
    private final DeviceGatewayRoleFilter filter;
    private Disposable subscription;

    public ClusterDeviceGatewayManager(DeviceGatewayPropertiesManager propertiesManager, EventBus events,
                                       DeviceGatewayRoleFilter filter) {
        super(propertiesManager);
        this.events = events;
        this.filter = filter;
    }

    @PostConstruct
    public void listenCluster() {
        subscription = ClusterChanges.listen(events, TOPIC, (action, id) -> switch (action) {
            case "start" -> doStart(id);
            case "pause" -> super.pause(id);
            case "shutdown" -> doShutdown(id);
            case "reload" -> doReload(id);
            default -> Mono.empty();
        });
    }

    @PreDestroy
    public void stopCluster() {
        if (subscription != null) {
            subscription.dispose();
        }
    }

    @Override
    protected boolean isAllowed(DeviceGatewayProperties properties) {
        return filter.allows(properties, Cluster.tags());
    }

    @Override
    public Mono<Void> doStart(String id) {
        return propertiesManager.getProperties(id).flatMap(properties ->
            isAllowed(properties) ? super.doStart(id) : doShutdown(id));
    }

    @Override
    public Mono<Void> start(String id) {
        return change("start", id, () -> doStart(id));
    }

    @Override
    public Mono<Void> pause(String id) {
        return change("pause", id, () -> super.pause(id));
    }

    @Override
    public Mono<Void> shutdown(String id) {
        return change("shutdown", id, () -> doShutdown(id));
    }

    @Override
    public Mono<Void> reload(String id) {
        return change("reload", id, () -> doReload(id));
    }

    private Mono<Void> change(String action, String id, Supplier<Mono<Void>> local) {
        return Mono.defer(local).then(ClusterChanges.publish(events, TOPIC + "/" + action, id));
    }
}
