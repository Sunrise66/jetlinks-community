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
package org.jetlinks.community.configure.cluster.event;

import com.alibaba.fastjson.JSONArray;
import com.alibaba.fastjson.JSONObject;
import org.hswebframework.ezorm.core.param.Term;
import org.hswebframework.web.api.crud.entity.GenericEntity;
import org.hswebframework.web.authorization.DefaultDimensionType;
import org.hswebframework.web.authorization.simple.SimpleAuthentication;
import org.hswebframework.web.authorization.simple.SimpleDimension;
import org.hswebframework.web.authorization.simple.SimplePermission;
import org.hswebframework.web.authorization.simple.SimpleUser;
import org.jetlinks.community.authorize.FastSerializableAuthentication;
import org.junit.jupiter.api.Test;
import org.springframework.dao.InvalidDataAccessApiUsageException;

import java.io.InvalidClassException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class EventPayloadCodecTest {
    @Test
    void preservesInheritedEntityIdAndNestedQueryTerms() throws Exception {
        var term = Term.of("enabled", "eq", true);
        var encoded = EventPayloadCodec.encode(entity(term), Map.of());
        var decoded = EventPayloadCodec.decode("/entity", encoded).decode(EventEntity.class);

        assertEquals("entity-1", decoded.getId());
        var restored = assertInstanceOf(Term.class, decoded.details);
        assertEquals("enabled", restored.getColumn());
        assertEquals(true, restored.getValue());
    }

    @Test
    void preservesSimpleAndFastAuthenticationGraphs() throws Exception {
        var auth = new SimpleAuthentication();
        var user = SimpleUser.builder().id("user-1").username("operator").build();
        auth.setUser(user);
        auth.setPermissions(List.of(SimplePermission.builder().id("device").actions(Set.of("query")).build()));
        auth.setDimensions(List.of(SimpleDimension.of("role-1", "Ops", DefaultDimensionType.role, Map.of())));
        auth.setAttribute("scope", Term.of("tenantId", "eq", "tenant-1"));

        for (var value : List.of(auth, (SimpleAuthentication) FastSerializableAuthentication.of(auth))) {
            var encoded = EventPayloadCodec.encode(value, Map.of());
            var restored = assertInstanceOf(value.getClass(), EventPayloadCodec.decode("/auth", encoded).getPayload());

            assertEquals("user-1", restored.getUser().getId());
            assertTrue(restored.hasPermission("device", Set.of("query")));
            assertTrue(restored.getDimension(DefaultDimensionType.role, "role-1").isPresent());
            var scope = assertInstanceOf(Term.class, restored.getAttribute("scope").orElseThrow());
            assertEquals("tenant-1", scope.getValue());
        }
    }

    @Test
    void jsonTypesUseTheirWireTagsWhileJavaSerializationRejectsThemAndOtherUnlistedClasses() throws Exception {
        var json = new JSONObject();
        json.put("values", new JSONArray(List.of("a", 42)));
        var direct = EventPayloadCodec.encode(json, Map.of("json", json.getJSONArray("values")));

        var decoded = EventPayloadCodec.decode("/json", direct);
        var restored = assertInstanceOf(JSONObject.class, decoded.getPayload());
        assertInstanceOf(JSONArray.class, restored.get("values"));
        assertInstanceOf(JSONArray.class, decoded.getHeaders().get("json"));
        assertEquals(json, restored);

        for (var unlisted : List.of(json, new InvalidDataAccessApiUsageException("unlisted"))) {
            var serialized = EventPayloadCodec.encode(entity(unlisted), Map.of());
            assertThrows(InvalidClassException.class, () -> EventPayloadCodec.decode("/rejected", serialized));
        }
    }

    private EventEntity entity(Object details) {
        var entity = new EventEntity();
        entity.setId("entity-1");
        entity.details = details;
        return entity;
    }

    private static class EventEntity extends GenericEntity<String> {
        private Object details;
    }
}
