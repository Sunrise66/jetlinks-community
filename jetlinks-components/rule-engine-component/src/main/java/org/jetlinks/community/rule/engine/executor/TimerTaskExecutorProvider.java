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
package org.jetlinks.community.rule.engine.executor;

import org.hswebframework.web.bean.FastBeanCopier;
import org.jetlinks.community.lock.ClusterTaskClaims;
import org.jetlinks.community.TimerSpec;
import org.jetlinks.rule.engine.api.RuleConstants;
import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import org.jetlinks.rule.engine.api.task.Task;
import org.jetlinks.rule.engine.api.task.TaskExecutor;
import org.jetlinks.rule.engine.api.task.TaskExecutorProvider;
import org.jetlinks.rule.engine.defaults.AbstractTaskExecutor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Component;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.SignalType;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.ZoneId;
import java.util.concurrent.ThreadLocalRandom;
import java.util.Date;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.HashMap;
import java.util.Map;

@Component
public class TimerTaskExecutorProvider implements TaskExecutorProvider {
    private final ClusterTaskClaims claims;

    public TimerTaskExecutorProvider() {
        this.claims = null;
    }

    @Autowired
    public TimerTaskExecutorProvider(ObjectProvider<ClusterTaskClaims> claims) {
        this.claims = claims.getIfAvailable();
    }

    @Override
    public String getExecutor() {
        return "timer";
    }

    @Override
    public Mono<TaskExecutor> createTask(ExecutionContext context) {
        return Mono.just(new TimerTaskExecutor(context, claims));
    }

    static class TimerTaskExecutor extends AbstractTaskExecutor {

        TimerSpec spec;
        private final ClusterTaskClaims claims;

        public TimerTaskExecutor(ExecutionContext context, ClusterTaskClaims claims) {
            super(context);
            this.claims = claims;
            spec = FastBeanCopier.copy(context.getJob().getConfiguration(), new TimerSpec());
        }

        @Override
        public String getName() {
            return "定时调度";
        }

        @Override
        protected Disposable doStart() {
            return execute();
        }

        private Disposable execute() {
            if (claims == null) {
                return spec.flux().onBackpressureDrop().concatMap(this::emit).subscribe();
            }
            var job = context.getJob();
            String key = "rule:timer:" + job.getInstanceId() + ":" + job.getNodeId();
            return spec.scheduledTicks()
                .onBackpressureDrop()
                .concatMap(tick -> claims.claim(key, tick.scheduledAtMillis() / 1000, Duration.ofMinutes(2))
                    .filter(Boolean::booleanValue)
                    .flatMap(claimed -> emit(tick.index()))
                    .onErrorResume(error -> context.onError(error, null).then()), 0)
                .subscribe();
        }

        private Mono<Void> emit(long index) {
            return Mono.defer(() -> {
                Map<String, Object> data = new HashMap<>();
                long currentTime = System.currentTimeMillis();
                data.put("timestamp", currentTime);
                data.put("_now", currentTime);
                data.put("times", index);
                RuleData ruleData = context.newRuleData(data);
                return context.getOutput()
                    .write(ruleData)
                    .then(context.fireEvent(RuleConstants.Event.result, ruleData)).then();
            })
                .onErrorResume(error -> context.onError(error, null).then())
                .as(tracer());
        }

        @Override
        public void reload() {
            spec = FastBeanCopier.copy(context.getJob().getConfiguration(), new TimerSpec());
            if (disposable != null) {
                disposable.dispose();
            }
            disposable = doStart();
        }

        @Override
        public void validate() {
            TimerSpec spec = FastBeanCopier.copy(context.getJob().getConfiguration(), new TimerSpec());
            spec.nextDurationBuilder();
            spec.createTimeFilter();
        }

        @Override
        public synchronized void shutdown() {
            super.shutdown();
        }


    }

    public static Flux<ZonedDateTime> getLastExecuteTimes(String cronExpression, Date from, long times) {
        return Flux.defer(() -> Flux
            .fromIterable(TimerSpec
                              .cron(cronExpression)
                              .getNextExecuteTimes(ZonedDateTime.ofInstant(from.toInstant(), ZoneId.systemDefault()), times)));
    }
}
