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

import org.jetlinks.community.configure.cluster.Cluster;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.scheduler.Scheduler;
import org.jetlinks.rule.engine.api.scheduler.SchedulerSelector;
import org.jetlinks.rule.engine.api.task.Task;
import org.jetlinks.rule.engine.cluster.SchedulerRegistry;
import org.jetlinks.supports.scalecube.ExtendedCluster;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public final class ClusterSchedulerSelector implements SchedulerSelector {
    public static final String MINIMUM_LOAD = "minimumLoad";

    private final SchedulerRegistry registry;
    private final ExtendedCluster cluster;
    private final Map<String, String> requiredTags;

    public ClusterSchedulerSelector(SchedulerRegistry registry, ExtendedCluster cluster, Map<String, String> requiredTags) {
        this.registry = registry;
        this.cluster = cluster;
        this.requiredTags = Map.copyOf(requiredTags);
    }

    static boolean isSingleton(ScheduleJob job) {
        var rule = job.getSchedulingRule();
        return "timer".equals(job.getExecutor()) || (rule != null
            && (MINIMUM_LOAD.equals(rule.getType()) || "single".equals(rule.getType())));
    }

    @Override
    public Flux<Scheduler> select(Flux<Scheduler> schedulers, ScheduleJob job) {
        Flux<Scheduler> candidates = schedulers.filter(scheduler -> matchesTags(scheduler.getId(), job));
        if (!isSingleton(job)) {
            return candidates;
        }
        return candidates
            .flatMap(scheduler -> scheduler.totalTask()
                .defaultIfEmpty(0L)
                .timeout(Duration.ofSeconds(3))
                .map(load -> new Candidate(scheduler, load))
                .onErrorResume(error -> Mono.empty()))
            .collectList()
            .flatMapIterable(list -> list.stream().min(candidateOrder(job)).map(Candidate::scheduler).stream().toList());
    }

    private Comparator<Candidate> candidateOrder(ScheduleJob job) {
        return Comparator.comparingLong(Candidate::load)
            .thenComparingInt(candidate -> (job.getRuleId() + "\0" + job.getNodeId() + "\0" + candidate.scheduler().getId()).hashCode())
            .thenComparing(candidate -> candidate.scheduler().getId());
    }

    @Override
    public Mono<Boolean> test(Scheduler scheduler, ScheduleJob job) {
        if (!matchesTags(scheduler.getId(), job)) {
            return Mono.just(false);
        }
        return !isSingleton(job)
            ? Mono.just(true)
            : existingOrSelect(job).any(other -> scheduler.getId().equals(other.getId()));
    }

    Flux<Scheduler> existingOrSelect(ScheduleJob job) {
        return registry.getSchedulers()
            .filter(scheduler -> matchesTags(scheduler.getId(), job))
            .filterWhen(scheduler -> scheduler.canSchedule(job)
                .timeout(Duration.ofSeconds(3))
                .onErrorReturn(false))
            .collectList()
            .flatMapMany(candidates -> existingOrSelect(candidates, job));
    }

    private Flux<Scheduler> existingOrSelect(List<Scheduler> candidates, ScheduleJob job) {
        return Flux.fromIterable(candidates)
            .flatMap(scheduler -> scheduler.getSchedulingTask(job.getInstanceId())
                .filter(task -> job.getNodeId().equals(task.getJob().getNodeId()))
                .filterWhen(task -> task.getState().map(Task.State.running::equals))
                .hasElements()
                .timeout(Duration.ofSeconds(3))
                .onErrorReturn(false)
                .filter(Boolean::booleanValue)
                .map(found -> scheduler))
            .sort(Comparator.comparing(Scheduler::getId))
            .take(1)
            .switchIfEmpty(select(Flux.fromIterable(candidates), job));
    }

    private boolean matchesTags(String schedulerId, ScheduleJob job) {
        Map<String, String> filters = new HashMap<>(requiredTags);
        var rule = job.getSchedulingRule();
        if (rule != null && rule.getConfiguration() != null
            && rule.getConfiguration().get("tags") instanceof Map<?, ?> tags) {
            tags.forEach((key, value) -> filters.put(String.valueOf(key), String.valueOf(value)));
        }
        if (filters.isEmpty()) {
            return true;
        }

        return cluster.members().stream()
            .map(member -> cluster.<Map<String, String>>metadata(member).orElseGet(Map::of))
            .filter(tags -> schedulerId.equals(tags.get(Cluster.TAG_SCHEDULER_ID)))
            .anyMatch(tags -> tags.entrySet().containsAll(filters.entrySet()));
    }

    private record Candidate(Scheduler scheduler, long load) {
    }
}
