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

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ValidationDepth;
import org.hswebframework.web.crud.web.CommonWebFluxConfiguration;
import org.jetlinks.community.gateway.supports.DefaultDeviceGatewayManager;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.actuate.autoconfigure.availability.AvailabilityHealthContributorAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.availability.AvailabilityProbesAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.EndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.endpoint.web.WebEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.health.HealthEndpointAutoConfiguration;
import org.springframework.boot.actuate.autoconfigure.web.server.ManagementContextAutoConfiguration;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.availability.ApplicationAvailabilityAutoConfiguration;
import org.springframework.boot.autoconfigure.http.codec.CodecsAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.HttpHandlerAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.ReactiveWebServerFactoryAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.WebFluxAutoConfiguration;
import org.springframework.boot.availability.ApplicationAvailability;
import org.springframework.boot.availability.AvailabilityChangeEvent;
import org.springframework.boot.availability.ReadinessState;
import org.springframework.boot.availability.LivenessState;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.reactive.context.ReactiveWebServerApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.ReactiveRedisConnection;
import org.springframework.data.redis.connection.ReactiveRedisConnectionFactory;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.reactive.function.server.RouterFunction;
import org.springframework.web.reactive.function.server.RouterFunctions;
import org.springframework.web.reactive.function.server.ServerResponse;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class ClusterProbeHealthTest {
    @Test
    void probesExposeNativeJsonWithoutCredentialsAndUnavailableDependenciesReturn503() {
        try (var application = new SpringApplicationBuilder(ProbeApplication.class)
            .web(WebApplicationType.REACTIVE)
            .run("--server.port=0", "--jetlinks.cluster.enabled=false", "--spring.main.banner-mode=off")) {
            var server = (ReactiveWebServerApplicationContext) application;
            var client = WebTestClient.bindToServer()
                .baseUrl("http://127.0.0.1:" + server.getWebServer().getPort()).build();

            expectProbe(client, "liveness", 200, "UP");
            expectProbe(client, "readiness", 200, "UP");

            application.getBean(AtomicBoolean.class).set(false);
            expectProbe(client, "readiness", 503, "DOWN");
            expectProbe(client, "liveness", 200, "UP");

            application.getBean(AtomicBoolean.class).set(true);
            AvailabilityChangeEvent.publish(application, ReadinessState.REFUSING_TRAFFIC);
            expectProbe(client, "readiness", 503, "OUT_OF_SERVICE");
            AvailabilityChangeEvent.publish(application, LivenessState.BROKEN);
            expectProbe(client, "liveness", 503, "DOWN");
        }
    }

    @Test
    void contextShutdownDrainsHttpBeforeStoppingGateway() throws Exception {
        try (var application = new SpringApplicationBuilder(ProbeApplication.class)
            .web(WebApplicationType.REACTIVE)
            .run("--server.port=0", "--jetlinks.cluster.enabled=false", "--spring.main.banner-mode=off")) {
            var server = (ReactiveWebServerApplicationContext) application;
            var client = WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + server.getWebServer().getPort())
                .responseTimeout(Duration.ofSeconds(10)).build();
            var route = application.getBean(SlowResponse.class);
            var gateway = application.getBean(DefaultDeviceGatewayManager.class);
            var availability = application.getBean(ApplicationAvailability.class);

            var request = CompletableFuture.runAsync(() -> client.get().uri("/test-slow")
                .exchange().expectStatus().isOk().expectBody(String.class).isEqualTo("complete"));
            assertTrue(route.entered.await(5, TimeUnit.SECONDS));
            var stop = CompletableFuture.runAsync(application::close);
            try {
                await().atMost(Duration.ofSeconds(5)).until(() ->
                    availability.getReadinessState() == ReadinessState.REFUSING_TRAFFIC);
                verify(gateway, never()).stopAll();
            } finally {
                route.finish.tryEmitEmpty();
            }
            request.get(10, TimeUnit.SECONDS);
            stop.get(10, TimeUnit.SECONDS);
            verify(gateway).stopAll();
        }
    }

    private static void expectProbe(WebTestClient client, String group, int status, String health) {
        client.get().uri("/actuator/health/" + group).exchange()
            .expectStatus().isEqualTo(status)
            .expectBody().jsonPath("$.status").isEqualTo(health)
            .jsonPath("$.result").doesNotExist().jsonPath("$.components").doesNotExist();
    }

    @SpringBootConfiguration(proxyBeanMethods = false)
    @ImportAutoConfiguration({
        ApplicationAvailabilityAutoConfiguration.class,
        ReactiveWebServerFactoryAutoConfiguration.class, WebFluxAutoConfiguration.class, HttpHandlerAutoConfiguration.class,
        CodecsAutoConfiguration.class, JacksonAutoConfiguration.class,
        EndpointAutoConfiguration.class, WebEndpointAutoConfiguration.class,
        HealthEndpointAutoConfiguration.class, AvailabilityHealthContributorAutoConfiguration.class,
        AvailabilityProbesAutoConfiguration.class, ManagementContextAutoConfiguration.class
    })
    @Import({ClusterReadinessHealthIndicator.class, ClusterGracefulShutdown.class, CommonWebFluxConfiguration.class})
    static class ProbeApplication {
        @Bean
        DefaultDeviceGatewayManager gateways() {
            var manager = mock(DefaultDeviceGatewayManager.class);
            when(manager.stopAll()).thenReturn(Mono.empty());
            return manager;
        }

        @Bean
        SlowResponse slowResponse() {
            return new SlowResponse();
        }

        @Bean
        RouterFunction<ServerResponse> slowRoute(SlowResponse response) {
            return RouterFunctions.route().GET("/test-slow", request -> {
                response.entered.countDown();
                return response.finish.asMono().then(ServerResponse.ok().bodyValue("complete"));
            }).build();
        }

        @Bean
        AtomicBoolean redisAvailable() {
            return new AtomicBoolean(true);
        }

        @Bean
        ConnectionFactory database() {
            var database = mock(ConnectionFactory.class);
            var connection = mock(Connection.class);
            when(database.create()).thenAnswer(call -> Mono.just(connection));
            when(connection.validate(ValidationDepth.REMOTE)).thenAnswer(call -> Mono.just(true));
            when(connection.close()).thenReturn(Mono.empty());
            return database;
        }

        @Bean
        ReactiveRedisConnectionFactory redis(AtomicBoolean redisAvailable) {
            var factory = mock(ReactiveRedisConnectionFactory.class);
            var connection = mock(ReactiveRedisConnection.class);
            when(factory.getReactiveConnection()).thenReturn(connection);
            when(connection.ping()).thenReturn(Mono.defer(() -> redisAvailable.get() ? Mono.just("PONG")
                : Mono.error(new IllegalStateException("Redis unavailable"))));
            when(connection.closeLater()).thenReturn(Mono.empty());
            return factory;
        }
    }

    static final class SlowResponse {
        final CountDownLatch entered = new CountDownLatch(1);
        final Sinks.Empty<Void> finish = Sinks.empty();
    }
}
