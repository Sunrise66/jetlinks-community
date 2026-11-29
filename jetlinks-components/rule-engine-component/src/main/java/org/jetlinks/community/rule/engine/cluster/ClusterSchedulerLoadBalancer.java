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
package org.jetlinks.community.rule.engine.cluster;

import lombok.extern.slf4j.Slf4j;
import org.jetlinks.core.event.EventBus;
import org.jetlinks.core.trace.MonoTracer;
import org.jetlinks.rule.engine.api.scheduler.Scheduler;
import org.jetlinks.rule.engine.api.scheduler.SchedulerSelector;
import org.jetlinks.rule.engine.api.task.Task;
import org.jetlinks.rule.engine.api.task.TaskSnapshot;
import org.jetlinks.rule.engine.cluster.balancer.DefaultSchedulerLoadBalancer;
import org.jetlinks.rule.engine.cluster.RuleInstanceRepository;
import org.jetlinks.rule.engine.cluster.SchedulerRegistry;
import org.jetlinks.rule.engine.cluster.TaskSnapshotRepository;
import org.springframework.boot.CommandLineRunner;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Comparator;
import javax.annotation.PreDestroy;

/**
 * 集群调度负载均衡器，用于对调度器任务进行负载均衡处理
 *
 * @author zhouhao
 * @since 1.3
 */
@Slf4j
public class ClusterSchedulerLoadBalancer extends DefaultSchedulerLoadBalancer implements CommandLineRunner {

    private final RuleInstanceRepository instanceRepository;
    private Disposable work;

    public ClusterSchedulerLoadBalancer(EventBus eventBus,
                                        SchedulerRegistry registry,
                                        TaskSnapshotRepository snapshotRepository,
                                        RuleInstanceRepository instanceRepository,
                                        SchedulerSelector selector) {
        super(eventBus, registry, snapshotRepository, selector);
        this.instanceRepository = instanceRepository;
    }

    @Override
    @PreDestroy
    public void cleanup() {
        if (work != null) {
            work.dispose();
        }
        super.cleanup();
    }

    @Override
    public void run(String... args) {

        var startup = this
            .setupAsync()//恢复之前的调度
            .delayElement(Duration.ofMillis(2000))
            .then(
                instanceRepository
                    .findAll()
                    .flatMap(instance -> this
                        //使用本地调度器进行负载,实现集群新增节点时的弹性调度
                        .reBalance(registry.getLocalSchedulers(), instance, true)
                        .onErrorResume(err -> {
                            log.error("Re Balance Rule [{}] error", instance.getId(), err);
                            return Mono.empty();
                        }))
                    .then()
            )
            .as(MonoTracer.create("/rule-engine/scheduler/startup"));
        if (schedulerSelector instanceof ClusterSchedulerSelector selector) {
            work = startup.onErrorResume(error -> {
                log.warn("Could not restore local rule tasks", error);
                return Mono.empty();
            }).thenMany(Flux.merge(
                registry.handleSchedulerLeave().map(event -> 0L),
                Flux.interval(Duration.ZERO, Duration.ofSeconds(10))))
                .onBackpressureLatest()
                .concatMap(tick -> recoverSingletons(selector)
                    .onErrorResume(error -> {
                        log.warn("Could not recover singleton rule tasks", error);
                        return Mono.empty();
                    }), 0)
                .subscribe();
        } else {
            work = startup.subscribe();
        }
    }

    private Mono<Void> recoverSingletons(ClusterSchedulerSelector selector) {
        return registry.getSchedulers()
            .sort(Comparator.comparing(Scheduler::getId))
            .collectList()
            .filter(online -> !online.isEmpty() && registry.getLocalSchedulers().stream()
                .anyMatch(local -> local.getId().equals(online.get(0).getId())))
            .flatMapMany(online -> snapshotRepository.findBySchedulerIdNotIn(
                online.stream().map(Scheduler::getId).toList()))
            .filter(snapshot -> snapshot.getState() == Task.State.running
                && ClusterSchedulerSelector.isSingleton(snapshot.getJob()))
            .concatMap(snapshot -> recoverSingleton(snapshot, selector)
                .onErrorResume(error -> {
                    log.warn("Could not move singleton rule job [{}]", snapshot.getJob(), error);
                    return Mono.empty();
                }))
            .then();
    }

    private Mono<Void> recoverSingleton(TaskSnapshot snapshot, ClusterSchedulerSelector selector) {
        var job = snapshot.getJob();
        return selector.existingOrSelect(job)
            .flatMap(scheduler -> scheduler.getSchedulingTask(job.getInstanceId())
                .filter(task -> job.getNodeId().equals(task.getJob().getNodeId()))
                .next()
                .flux()
                .switchIfEmpty(scheduler.schedule(job)))
            .flatMap(task -> task.start().then(task.dump()))
            .collectList()
            .filter(recovered -> !recovered.isEmpty())
            .flatMap(recovered -> snapshotRepository.saveTaskSnapshots(Flux.fromIterable(recovered))
                .then(snapshotRepository.removeTaskById(snapshot.getId())));
    }
}
