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
package org.jetlinks.community.io.file.web;

import org.hswebframework.web.authorization.Authentication;
import org.hswebframework.web.authorization.annotation.DeleteAction;
import org.hswebframework.web.authorization.annotation.Resource;
import org.hswebframework.web.crud.web.CommonWebFluxConfiguration;
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.io.file.FileManager;
import org.jetlinks.community.io.file.FileProperties;
import org.jetlinks.community.web.ErrorControllerAdvice;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.http.codec.CodecsAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.HttpHandlerAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.ReactiveWebServerFactoryAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.WebFluxAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.WebFilter;
import reactor.core.publisher.Mono;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

@SpringBootTest(classes = FileManagerDeleteControllerTest.Application.class,
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {"server.address=127.0.0.1", "spring.main.web-application-type=reactive",
        "hsweb.webflux.response-wrapper.enabled=true"})
class FileManagerDeleteControllerTest {
    private static final String TEST_ACTOR = "X-Test-Actor";

    @LocalServerPort
    private int port;

    @Autowired
    private FileManager files;

    @BeforeEach
    void resetFileManager() {
        reset(files);
    }

    @Test
    void declaresFileManagerDeletePermission() throws Exception {
        var method = FileManagerController.class.getMethod("delete", String.class);
        assertEquals(FileProperties.PERMISSION_ID, method.getAnnotation(Resource.class).id());
        assertTrue(method.isAnnotationPresent(DeleteAction.class));
    }

    @Test
    void deniesAnonymousAndUsersWithoutDeletePermission() {
        client().delete().uri("/file/file-id").exchange()
            .expectStatus().isUnauthorized().expectBody().jsonPath("$.status").isEqualTo(401);
        client().delete().uri("/file/file-id").header(TEST_ACTOR, "reader").exchange()
            .expectStatus().isForbidden().expectBody().jsonPath("$.status").isEqualTo(403);
        verifyNoInteractions(files);
    }

    @Test
    void delegatesDeletionWithPermissionAndReturnsEmptyNoContent() {
        when(files.delete("file-id")).thenReturn(Mono.empty());
        client().delete().uri("/file/file-id").header(TEST_ACTOR, "manager").exchange()
            .expectStatus().isNoContent().expectBody().isEmpty();
        verify(files).delete("file-id");
    }

    @Test
    void mapsMissingFileAndRejectsInvalidId() {
        when(files.delete("missing")).thenReturn(Mono.error(new BusinessException.NoStackTrace("error.file_not_found")));
        client().delete().uri("/file/missing").header(TEST_ACTOR, "manager").exchange()
            .expectStatus().isNotFound().expectBody().jsonPath("$.status").isEqualTo(404);
        client().delete().uri("/file/{id}", " ").header(TEST_ACTOR, "manager").exchange()
            .expectStatus().isBadRequest().expectBody().jsonPath("$.status").isEqualTo(400);
        verify(files).delete("missing");
        verifyNoMoreInteractions(files);
    }

    @Test
    void wrapsOrdinaryControllerResponses() {
        client().get().uri("/test/wrapped").exchange().expectStatus().isOk().expectBody()
            .jsonPath("$.status").isEqualTo(200)
            .jsonPath("$.result.value").isEqualTo("wrapped");
    }

    private WebTestClient client() {
        return WebTestClient.bindToServer().baseUrl("http://127.0.0.1:" + port).build();
    }

    @Configuration(proxyBeanMethods = false)
    @ImportAutoConfiguration({
        ReactiveWebServerFactoryAutoConfiguration.class, WebFluxAutoConfiguration.class, HttpHandlerAutoConfiguration.class,
        CodecsAutoConfiguration.class, JacksonAutoConfiguration.class
    })
    @Import({CommonWebFluxConfiguration.class, ErrorControllerAdvice.class, ControlController.class})
    static class Application {
        @Bean
        FileManager fileManager() {
            return mock(FileManager.class);
        }

        @Bean
        FileManagerController fileManagerController(FileManager files) {
            return new FileManagerController(files, null, new FileProperties());
        }

        @Bean
        WebFilter testAuthentication() {
            return (exchange, chain) -> {
                String actor = exchange.getRequest().getHeaders().getFirst(TEST_ACTOR);
                if (actor == null) {
                    return chain.filter(exchange);
                }
                var authentication = mock(Authentication.class);
                when(authentication.hasPermission(FileProperties.PERMISSION_ID, "delete")).thenReturn("manager".equals(actor));
                return chain.filter(exchange).contextWrite(context -> context.put(Authentication.class, authentication));
            };
        }
    }

    @RestController
    static class ControlController {
        @GetMapping("/test/wrapped")
        public Mono<Map<String, String>> wrapped() {
            return Mono.just(Map.of("value", "wrapped"));
        }
    }
}
