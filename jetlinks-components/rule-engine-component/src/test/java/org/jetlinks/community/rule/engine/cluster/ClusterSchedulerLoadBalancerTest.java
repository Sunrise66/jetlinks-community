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

import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.scheduler.Scheduler;
import org.jetlinks.rule.engine.api.task.Task;
import org.jetlinks.rule.engine.api.task.TaskSnapshot;
import org.jetlinks.rule.engine.cluster.RuleInstanceRepository;
import org.jetlinks.rule.engine.cluster.SchedulerRegistry;
import org.jetlinks.rule.engine.cluster.TaskSnapshotRepository;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.List;
import java.util.Map;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class ClusterSchedulerLoadBalancerTest {
    @Test
    void restoresRunningSingletonFromDepartedSchedulerAndRemovesStaleSnapshot() {
        var registry = mock(SchedulerRegistry.class);
        var repository = mock(TaskSnapshotRepository.class);
        var instances = mock(RuleInstanceRepository.class);
        var primary = mock(Scheduler.class);
        var survivor = mock(Scheduler.class);
        var leave = Sinks.many().multicast().<Scheduler>directBestEffort();
        var online = new AtomicBoolean(true);
        var starts = new AtomicInteger();
        var active = new AtomicBoolean();

        when(primary.getId()).thenReturn("primary");
        when(survivor.getId()).thenReturn("survivor");
        when(survivor.totalTask()).thenReturn(Mono.just(0L));
        when(registry.getLocalSchedulers()).thenReturn(List.of(survivor));
        when(registry.getSchedulers()).thenReturn(Flux.defer(() -> online.get()
            ? Flux.just(primary, survivor)
            : Flux.just(survivor)));
        when(registry.handleSchedulerLeave()).thenReturn(leave.asFlux());
        when(instances.findAll()).thenReturn(Flux.empty());
        when(repository.findBySchedulerId("survivor")).thenReturn(Flux.empty());

        var job = new ScheduleJob();
        job.setRuleId("rule");
        job.setInstanceId("rule");
        job.setNodeId("timer");
        job.setExecutor("timer");
        var old = snapshot("stale", "primary", job);
        when(repository.findBySchedulerIdNotIn(List.of("survivor")))
            .thenReturn(Flux.defer(() -> active.get() ? Flux.empty() : Flux.just(old)));
        when(repository.removeTaskById("stale")).thenReturn(Mono.fromRunnable(() -> active.set(true)));
        when(repository.saveTaskSnapshots(any())).thenAnswer(call -> Flux.from(call.getArgument(0)).then());
        when(survivor.canSchedule(job)).thenReturn(Mono.just(true));
        when(survivor.getSchedulingTask("rule")).thenReturn(Flux.empty());
        var task = mock(Task.class);
        when(task.start()).thenReturn(Mono.fromRunnable(starts::incrementAndGet));
        when(task.dump()).thenReturn(Mono.just(snapshot("moved", "survivor", job)));
        when(survivor.schedule(job)).thenReturn(Flux.just(task));

        var selector = new ClusterSchedulerSelector(registry, mock(ExtendedCluster.class), Map.of());
        var balancer = new ClusterSchedulerLoadBalancer(null, registry, repository, instances, selector);
        try {
            balancer.run();
            await().atMost(Duration.ofSeconds(5)).until(() -> leave.currentSubscriberCount() == 1);
            assertEquals(0, starts.get());
            online.set(false);
            leave.tryEmitNext(primary);
            await().atMost(Duration.ofSeconds(5)).untilTrue(active);
            assertEquals(1, starts.get());
            verify(repository).removeTaskById("stale");
        } finally {
            balancer.cleanup();
        }
    }

    private TaskSnapshot snapshot(String id, String scheduler, ScheduleJob job) {
        var snapshot = new TaskSnapshot();
        snapshot.setId(id);
        snapshot.setSchedulerId(scheduler);
        snapshot.setJob(job);
        snapshot.setState(Task.State.running);
        return snapshot;
    }
}
