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
import org.hswebframework.web.crud.configuration.AutoDDLProcessor;
import org.jetlinks.community.configure.cluster.lock.RedisClusterReactiveLockManager;
import org.jetlinks.community.lock.ReactiveLock;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.EventListener;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "jetlinks.cluster.enabled", havingValue = "true")
class ClusterStartupDdlLockConfiguration {
    private static final String GATE = "clusterStartupDdlGate";

    @Bean
    @ConditionalOnProperty(name = "jetlinks.cluster.startup-ddl-lock.enabled", havingValue = "true", matchIfMissing = true)
    static BeanFactoryPostProcessor protectAutoDdl() {
        return factory -> {
            for (String name : factory.getBeanNamesForType(AutoDDLProcessor.class, true, false)) {
                var definition = factory.getBeanDefinition(name);
                var dependencies = new LinkedHashSet<String>();
                if (definition.getDependsOn() != null) {
                    dependencies.addAll(List.of(definition.getDependsOn()));
                }
                dependencies.add(GATE);
                definition.setDependsOn(dependencies.toArray(String[]::new));
            }
        };
    }

    @Bean(GATE)
    @ConditionalOnProperty(name = "jetlinks.cluster.startup-ddl-lock.enabled", havingValue = "true", matchIfMissing = true)
    StartupDdlGate clusterStartupDdlGate(ClusterProperties properties, ReactiveRedisConnectionFactory redis,
                                        ConfigurableApplicationContext context) {
        var config = properties.getStartupDdlLock();
        var locks = RedisClusterReactiveLockManager.clusterOperations(new ReactiveStringRedisTemplate(redis),
            properties.getName(), config.getLeaseTime(), config.getWaitTimeout());
        return new StartupDdlGate(locks.getLock("startup-ddl-lock"), config.getWaitTimeout(), context);
    }

    @Slf4j
    static final class StartupDdlGate {
        private final ReactiveLock lock;
        private final Duration wait;
        private final ConfigurableApplicationContext context;
        private final Sinks.Empty<Void> acquired = Sinks.empty();
        private final Sinks.Empty<Void> release = Sinks.empty();
        private final Sinks.Empty<Void> finished = Sinks.empty();
        private final AtomicBoolean held = new AtomicBoolean();

        StartupDdlGate(ReactiveLock lock, Duration wait, ConfigurableApplicationContext context) {
            this.lock = lock;
            this.wait = wait;
            this.context = context;
        }

        @PostConstruct
        public void acquire() {
            lock.lock(Mono.defer(() -> {
                held.set(true);
                acquired.tryEmitEmpty();
                return release.asMono();
            })).doFinally(signal -> finished.tryEmitEmpty()).subscribe(ignored -> { }, error -> {
                acquired.tryEmitError(error);
                if (held.get()) {
                    log.error("Lost startup DDL lease while preparing the application", error);
                    Schedulers.boundedElastic().schedule(context::close);
                }
            });
            acquired.asMono().block(wait.plusSeconds(3));
        }

        @EventListener
        public void onReady(ApplicationReadyEvent event) {
            if (event.getApplicationContext() == context) {
                close();
            }
        }

        @PreDestroy
        public void close() {
            release.tryEmitEmpty();
            finished.asMono().block(Duration.ofSeconds(5));
        }
    }
}
