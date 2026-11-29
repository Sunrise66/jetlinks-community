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

import io.scalecube.cluster.Member;
import org.jetlinks.community.configure.cluster.Cluster;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.scheduler.Scheduler;
import org.jetlinks.rule.engine.api.scheduler.SchedulingRule;
import org.jetlinks.rule.engine.cluster.SchedulerRegistry;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.mockito.Mockito.*;

class ClusterSchedulerSelectorTest {
    @Test
    void prefersLeastLoadedTaggedSchedulerAndLeavesDeviceJobsOnAllEligibleNodes() {
        var registry = mock(SchedulerRegistry.class);
        var cluster = mock(ExtendedCluster.class);
        var a = scheduler("a", 7);
        var b = scheduler("b", 3);
        var c = scheduler("c", 0);
        var x = mock(Member.class);
        var y = mock(Member.class);
        var z = mock(Member.class);
        when(cluster.members()).thenReturn(List.of(x, y, z));
        when(cluster.metadata(x)).thenReturn(Optional.of(Map.of(Cluster.TAG_SCHEDULER_ID, "a", "role", "core", "zone", "1", "primary", "true")));
        when(cluster.metadata(y)).thenReturn(Optional.of(Map.of(Cluster.TAG_SCHEDULER_ID, "b", "role", "core", "zone", "2", "primary", "false")));
        when(cluster.metadata(z)).thenReturn(Optional.of(Map.of(Cluster.TAG_SCHEDULER_ID, "c", "role", "gateway")));
        var selector = new ClusterSchedulerSelector(registry, cluster, Map.of("role", "core"));
        var timer = job("timer");
        var device = job("scene");
        StepVerifier.create(selector.select(Flux.just(a, b, c), timer)).expectNext(b).verifyComplete();
        StepVerifier.create(selector.select(Flux.just(a, c), timer)).expectNext(a).verifyComplete();
        StepVerifier.create(selector.select(Flux.just(a, b, c), device)).expectNext(a, b).verifyComplete();

        var schedule = new SchedulingRule();
        schedule.setConfiguration(Map.of("tags", Map.of("zone", 1, "primary", true)));
        device.setSchedulingRule(schedule);
        StepVerifier.create(selector.select(Flux.just(a, b, c), device)).expectNext(a).verifyComplete();
    }

    @Test
    void resolvesEqualLoadTheSameWayRegardlessOfRegistryOrder() {
        var selector = new ClusterSchedulerSelector(mock(SchedulerRegistry.class), mock(ExtendedCluster.class), Map.of());
        var a = scheduler("a", 1);
        var b = scheduler("b", 1);
        var job = job("timer");
        var selected = selector.select(Flux.just(a, b), job).blockFirst();
        StepVerifier.create(selector.select(Flux.just(b, a), job)).expectNext(selected).verifyComplete();
    }

    private Scheduler scheduler(String id, long load) {
        var scheduler = mock(Scheduler.class);
        when(scheduler.getId()).thenReturn(id);
        when(scheduler.totalTask()).thenReturn(Mono.just(load));
        return scheduler;
    }

    private ScheduleJob job(String executor) {
        var job = new ScheduleJob();
        job.setExecutor(executor);
        job.setRuleId("rule");
        job.setNodeId("trigger");
        job.setInstanceId("rule-1");
        return job;
    }
}
