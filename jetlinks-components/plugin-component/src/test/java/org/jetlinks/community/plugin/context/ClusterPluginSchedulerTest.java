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
package org.jetlinks.community.plugin.context;

import org.jetlinks.community.lock.ClusterTaskClaims;
import org.jetlinks.core.monitor.Monitor;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

class ClusterPluginSchedulerTest {
    @Test
    void claimsEachClusterSlotOnceAndContinuesAfterOneNodeStops() {
        Set<Long> claimedSlots = ConcurrentHashMap.newKeySet();
        ClusterTaskClaims claims = (job, slot, retention) -> Mono.fromSupplier(() -> claimedSlots.add(slot));
        var first = new ClusterPluginScheduler("demo", Monitor.noop(), claims);
        var second = new ClusterPluginScheduler("demo", Monitor.noop(), claims);
        AtomicInteger firstSingleton = new AtomicInteger();
        AtomicInteger secondSingleton = new AtomicInteger();
        AtomicInteger firstLocal = new AtomicInteger();
        AtomicInteger secondLocal = new AtomicInteger();
        Duration interval = Duration.ofMillis(120);
        try {
            first.interval("singleton", count(firstSingleton), interval, true);
            second.interval("singleton", count(secondSingleton), interval, true);
            first.interval("local", count(firstLocal), interval, false);
            second.interval("local", count(secondLocal), interval, false);

            await().atMost(Duration.ofSeconds(4)).until(() ->
                claimedSlots.size() >= 5 && firstLocal.get() >= 5 && secondLocal.get() >= 5);
            first.cancel("singleton");
            second.cancel("singleton");
            assertEquals(claimedSlots.size(), firstSingleton.get() + secondSingleton.get());
            assertTrue(claimedSlots.size() >= 5);

            first.dispose();
            int before = secondSingleton.get();
            second.interval("singleton", count(secondSingleton), interval, true);
            await().atMost(Duration.ofSeconds(3)).until(() -> secondSingleton.get() >= before + 3);
        } finally {
            first.dispose();
            second.dispose();
        }
    }

    @Test
    void singletonFlagUsesNativeLocalTimingInStandalone() {
        var scheduler = new ClusterPluginScheduler("standalone");
        var runs = new AtomicInteger();
        try {
            scheduler.interval("local", count(runs), Duration.ofMillis(60), true);
            await().atMost(Duration.ofSeconds(2)).until(() -> runs.get() >= 2);
        } finally {
            scheduler.dispose();
        }
    }

    private Mono<Void> count(AtomicInteger counter) {
        return Mono.fromRunnable(counter::incrementAndGet);
    }
}
