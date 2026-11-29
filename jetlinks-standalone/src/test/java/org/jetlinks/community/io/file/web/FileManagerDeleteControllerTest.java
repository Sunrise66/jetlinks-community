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
import org.hswebframework.web.exception.BusinessException;
import org.jetlinks.community.io.file.FileManager;
import org.jetlinks.community.io.file.FileProperties;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Mono;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.*;

class FileManagerDeleteControllerTest {
    private final FileManager files = mock(FileManager.class);
    private final FileManagerController controller = new FileManagerController(files, null, new FileProperties());

    @Test
    void declaresFileManagerDeletePermission() throws Exception {
        var method = FileManagerController.class.getMethod("delete", String.class);
        assertEquals(FileProperties.PERMISSION_ID, method.getAnnotation(Resource.class).id());
        assertTrue(method.isAnnotationPresent(DeleteAction.class));
    }

    @Test
    void deniesAnonymousAndUsersWithoutDeletePermission() {
        client(null).delete().uri("/file/file-id").exchange().expectStatus().isUnauthorized();
        client(mock(Authentication.class)).delete().uri("/file/file-id").exchange().expectStatus().isForbidden();
        verifyNoInteractions(files);
    }

    @Test
    void delegatesDeletionWithPermission() {
        when(files.delete("file-id")).thenReturn(Mono.empty());
        client(fileManager()).delete().uri("/file/file-id").exchange().expectStatus().isNoContent();
        verify(files).delete("file-id");
    }

    @Test
    void mapsMissingFileAndRejectsInvalidId() {
        when(files.delete("missing")).thenReturn(Mono.error(new BusinessException.NoStackTrace("error.file_not_found")));
        var client = client(fileManager());
        client.delete().uri("/file/missing").exchange().expectStatus().isNotFound();
        client.delete().uri("/file/{id}", " ").exchange().expectStatus().isBadRequest();
        verify(files).delete("missing");
        verifyNoMoreInteractions(files);
    }

    private static Authentication fileManager() {
        var authentication = mock(Authentication.class);
        when(authentication.hasPermission(FileProperties.PERMISSION_ID, "delete")).thenReturn(true);
        return authentication;
    }

    private WebTestClient client(Authentication authentication) {
        var builder = WebTestClient.bindToController(controller);
        if (authentication != null) {
            builder.webFilter((exchange, chain) -> chain.filter(exchange)
                .contextWrite(context -> context.put(Authentication.class, authentication)));
        }
        return builder.build();
    }
}
