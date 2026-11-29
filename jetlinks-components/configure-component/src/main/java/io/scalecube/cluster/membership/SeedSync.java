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
package io.scalecube.cluster.membership;

import io.scalecube.cluster.Member;
import io.scalecube.cluster.transport.api.Message;

import java.util.List;

/** Creates the periodic membership SYNC message used by ScaleCube 2.6.12. */
public final class SeedSync {
    private SeedSync() {
    }

    public static Message request(Member local) {
        return Message.withData(new SyncData(List.of(new MembershipRecord(local, MemberStatus.ALIVE, 0))))
            .sender(local.address())
            .qualifier(MembershipProtocolImpl.SYNC)
            .build();
    }
}
