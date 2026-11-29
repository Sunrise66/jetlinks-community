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

import org.jetlinks.community.lock.ClusterTaskClaims;
import org.jetlinks.core.monitor.Monitor;
import org.jetlinks.rule.engine.api.RuleData;
import org.jetlinks.rule.engine.api.scheduler.ScheduleJob;
import org.jetlinks.rule.engine.api.task.ExecutionContext;
import org.jetlinks.rule.engine.api.task.Output;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.Set;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class ClusterTimerTaskTest {
    @Test
    void duplicateTasksEmitOncePerSlotAndSurvivorKeepsEmittingAfterShutdown() {
        Set<Long> claimed = ConcurrentHashMap.newKeySet();
        ClusterTaskClaims claims = (key, slot, retention) -> Mono.fromSupplier(() -> claimed.add(slot));
        AtomicInteger left = new AtomicInteger();
        AtomicInteger right = new AtomicInteger();
        var first = new TimerTaskExecutorProvider.TimerTaskExecutor(context(left), claims);
        var second = new TimerTaskExecutorProvider.TimerTaskExecutor(context(right), claims);
        try {
            first.start();
            second.start();
            await().atMost(Duration.ofSeconds(9)).until(() -> left.get() + right.get() >= 5);
            first.shutdown();
            int before = right.get();
            await().atMost(Duration.ofSeconds(5)).until(() -> right.get() >= before + 2);
            second.shutdown();
            assertEquals(claimed.size(), left.get() + right.get());
        } finally {
            first.shutdown();
            second.shutdown();
        }
    }

    private ExecutionContext context(AtomicInteger executions) {
        var context = mock(ExecutionContext.class);
        var job = new ScheduleJob();
        job.setInstanceId("instance");
        job.setNodeId("node");
        job.setExecutor("timer");
        job.setConfiguration(Map.of("cron", "*/1 * * * * ?"));
        when(context.getJob()).thenReturn(job);
        when(context.monitor()).thenReturn(Monitor.noop());
        when(context.getOutput()).thenReturn(mock(Output.class));
        when(context.getOutput().write(any(RuleData.class))).thenReturn(Mono.fromSupplier(() -> {
            executions.incrementAndGet();
            return true;
        }));
        when(context.newRuleData(any())).thenReturn(mock(RuleData.class));
        when(context.fireEvent(anyString(), any(RuleData.class))).thenReturn(Mono.empty());
        when(context.onError(any(Throwable.class), isNull())).thenAnswer(call -> Mono.error(call.<Throwable>getArgument(0)));
        return context;
    }
}
