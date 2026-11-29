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

import lombok.extern.slf4j.Slf4j;
import org.jetlinks.community.gateway.supports.DefaultDeviceGatewayManager;
import org.jetlinks.community.network.ClusterNetworkManager;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.boot.web.context.WebServerGracefulShutdownLifecycle;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Slf4j
@Component
public final class ClusterGracefulShutdown implements SmartLifecycle {
    private final ObjectProvider<DefaultDeviceGatewayManager> gateways;
    private final ObjectProvider<ClusterNetworkManager> networks;
    private volatile boolean running;

    public ClusterGracefulShutdown(ObjectProvider<DefaultDeviceGatewayManager> gateways,
                                   ObjectProvider<ClusterNetworkManager> networks) {
        this.gateways = gateways;
        this.networks = networks;
    }

    @EventListener
    public void refuseTraffic(ContextClosedEvent event) {
        AvailabilityChangeEvent.publish(event.getApplicationContext(), ReadinessState.REFUSING_TRAFFIC);
    }

    @Override
    public void start() {
        running = true;
    }

    @Override
    public void stop() {
        try {
            gateways.ifAvailable(manager -> manager.stopAll().block(Duration.ofSeconds(15)));
        } catch (RuntimeException error) {
            log.warn("Timed out stopping device gateways", error);
        } finally {
            try {
                networks.ifAvailable(ClusterNetworkManager::shutdown);
            } finally {
                running = false;
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return WebServerGracefulShutdownLifecycle.SMART_LIFECYCLE_PHASE - 1;
    }
}
