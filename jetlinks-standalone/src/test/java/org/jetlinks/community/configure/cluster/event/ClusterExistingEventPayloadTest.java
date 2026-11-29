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

import org.jetlinks.community.authorize.AuthenticationSpec;
import org.jetlinks.community.notify.manager.entity.NotifySubscriberChannelEntity;
import org.jetlinks.community.notify.manager.enums.NotifyChannelState;
import org.jetlinks.community.rule.engine.entity.AlarmConfigEntity;
import org.jetlinks.community.rule.engine.enums.AlarmState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ClusterExistingEventPayloadTest {
    @Test
    void roundTripsAlarmConfigEntityWithInheritedId() throws Exception {
        var alarm = new AlarmConfigEntity();
        alarm.setId("alarm-1");
        alarm.setLevel(2);
        alarm.setState(AlarmState.enabled);

        var bytes = EventPayloadCodec.encode(alarm, Map.of());
        var restored = assertInstanceOf(AlarmConfigEntity.class,
            EventPayloadCodec.decode("/_sys/alarm/config/deleted", bytes).getPayload());
        assertEquals(alarm.getId(), restored.getId());
        assertEquals(alarm.getLevel(), restored.getLevel());
        assertEquals(alarm.getState(), restored.getState());
    }

    @Test
    void roundTripsNotifyChannelWithRolePermissionAndI18nFields() throws Exception {
        var roles = new AuthenticationSpec.RoleSpec();
        roles.setIdList(List.of("ops"));
        var permission = new AuthenticationSpec.PermissionSpec();
        permission.setId("device");
        permission.setActions(List.of("query"));
        var grant = new AuthenticationSpec();
        grant.setRole(roles);
        grant.setPermissions(List.of(permission));

        var channel = new NotifySubscriberChannelEntity();
        channel.setId("notify-1");
        channel.setState(NotifyChannelState.enabled);
        channel.setGrant(grant);
        channel.setChannelConfiguration(Map.of("settings", Map.of("enabled", true)));
        channel.setI18nMessages(Map.of("en_US", Map.of("name", "Operator alerts")));

        var bytes = EventPayloadCodec.encode(channel, Map.of());
        var restored = assertInstanceOf(NotifySubscriberChannelEntity.class,
            EventPayloadCodec.decode("/_sys/notify-channel/register", bytes).getPayload());
        assertEquals(channel.getId(), restored.getId());
        assertEquals(channel.getState(), restored.getState());
        assertEquals(roles.getIdList(), restored.getGrant().getRole().getIdList());
        assertEquals(permission.getActions(), restored.getGrant().getPermissions().get(0).getActions());
        assertEquals(channel.getChannelConfiguration(), restored.getChannelConfiguration());
        assertEquals(channel.getI18nMessages(), restored.getI18nMessages());
    }
}
