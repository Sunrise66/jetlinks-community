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



import java.util.List;
import java.util.Set;

record EventEnvelope(String originNodeId,
                     String eventId,
                     String topic,
                     byte[] payload,
                     boolean regular,
                     Set<String> sharedGroups,
                     List<EventRoute> routes,
                     long revision) {
    static EventEnvelope routes(String nodeId, List<EventRoute> routes, long revision) {
        return new EventEnvelope(nodeId, null, null, null, false, Set.of(), routes, revision);
    }

    static EventEnvelope event(String nodeId, String eventId, String topic, byte[] payload, boolean regular, Set<String> groups) {
        return new EventEnvelope(nodeId, eventId, topic, payload, regular, groups, null, 0);
    }
}
