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

import org.jetlinks.community.timescaledb.TimescaleDBProperties;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.web.server.Shutdown;
import org.springframework.core.io.ClassPathResource;
import org.springframework.mock.env.MockEnvironment;

import java.time.Duration;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ApplicationYamlBindingTest {

    @Test
    void bindsDefaultTimescaleDbAndClusterOperationsSettings() throws Exception {
        var environment = new MockEnvironment();
        var sources = new YamlPropertySourceLoader().load("standalone", new ClassPathResource("application.yml"));
        sources.forEach(environment.getPropertySources()::addLast);
        var binder = Binder.get(environment);

        var timescale = binder.bind("timescaledb", TimescaleDBProperties.class).get();
        assertTrue(timescale.isEnabled());
        assertTrue(timescale.isSharedSpring());
        assertEquals(Shutdown.GRACEFUL, binder.bind("server.shutdown", Shutdown.class).get());
        assertEquals(Duration.ofSeconds(30), binder.bind("spring.lifecycle.timeout-per-shutdown-phase", Duration.class).get());
        assertFalse(binder.bind("timescaledb.lifecycle.timeout-per-shutdown-phase", String.class).isBound());

        var excluded = binder.bind("hsweb.webflux.response-wrapper.excludes", Bindable.listOf(String.class)).get();
        assertTrue(excluded.contains("org.springframework.boot.actuate"));
        assertTrue(binder.bind("management.endpoint.health.probes.enabled", Boolean.class).get());
        assertTrue(binder.bind("management.health.livenessstate.enabled", Boolean.class).get());
        assertTrue(binder.bind("management.health.readinessstate.enabled", Boolean.class).get());
        assertEquals("never", binder.bind("management.endpoint.health.show-details", String.class).get());
        assertEquals(Set.of("health", "info"),
            binder.bind("management.endpoints.web.exposure.include", Bindable.setOf(String.class)).get());
        assertEquals(Set.of("readinessState", "clusterReadiness"),
            binder.bind("management.endpoint.health.group.readiness.include", Bindable.setOf(String.class)).get());
    }
}
