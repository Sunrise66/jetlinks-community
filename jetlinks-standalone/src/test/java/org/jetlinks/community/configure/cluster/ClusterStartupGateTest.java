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

import org.hswebframework.web.crud.configuration.AutoDDLProcessor;
import org.jetlinks.community.lock.ReactiveLock;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.beans.factory.support.RootBeanDefinition;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ClusterStartupGateTest {
    @Test
    void autoDdlRunsAfterTheLeaseGateAndKeepsExistingDependencies() {
        var factory = new DefaultListableBeanFactory();
        var ddl = new RootBeanDefinition(AutoDDLProcessor.class);
        ddl.setDependsOn("existingDependency");
        factory.registerBeanDefinition("autoDdlProcessor", ddl);

        ClusterStartupDdlLockConfiguration.protectAutoDdl().postProcessBeanFactory(factory);

        assertArrayEquals(new String[]{"existingDependency", "clusterStartupDdlGate"}, ddl.getDependsOn());
    }

    @Test
    void holdsLeaseUntilStartupReadinessAndAllowsNextNodeToEnter() {
        var lock = mock(ReactiveLock.class);
        var held = new AtomicBoolean();
        when(lock.lock(any(Mono.class))).thenAnswer(call ->
            Mono.defer(() -> {
                assertTrue(held.compareAndSet(false, true));
                return call.<Mono<Void>>getArgument(0).doFinally(signal -> held.set(false));
            }));

        var context = mock(ConfigurableApplicationContext.class);
        var gate = new ClusterStartupDdlLockConfiguration.StartupDdlGate(lock, Duration.ofSeconds(1), context);
        gate.acquire();
        assertTrue(held.get());
        gate.onReady(new ApplicationReadyEvent(new SpringApplication(), new String[0], context, Duration.ZERO));
        assertFalse(held.get());

        var next = new ClusterStartupDdlLockConfiguration.StartupDdlGate(lock, Duration.ofSeconds(1), context);
        next.acquire();
        assertTrue(held.get());
        next.close();
        assertFalse(held.get());
    }
}
