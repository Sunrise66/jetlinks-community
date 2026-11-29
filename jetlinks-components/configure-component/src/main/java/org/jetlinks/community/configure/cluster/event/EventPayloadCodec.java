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
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import org.jetlinks.community.authorize.FastSerializableAuthentication;
import org.jetlinks.core.event.TopicPayload;
import org.jetlinks.core.Payload;
import org.jetlinks.core.utils.SerializeUtils;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputFilter;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class EventPayloadCodec {
    private static final int VALUE = 0;
    private static final int BUFFER = 1;
    private static final int BINARY_PAYLOAD = 2;
    private static final int TOPIC_PAYLOAD = 3;
    private static final int MAP = 4;
    private static final int LIST = 5;
    private static final int SET = 6;
    private static final int JSON_OBJECT = 7;
    private static final int JSON_ARRAY = 8;
    private static final int MAX_DEPTH = 32;
    private static final ObjectInputFilter FILTER = ObjectInputFilter.Config.createFilter(
        "maxdepth=32;maxrefs=100000;maxarray=4194304;java.base/*;org.jetlinks.**;"
            + "org.hswebframework.web.api.crud.entity.*;"
            + "org.hswebframework.web.authorization.DefaultDimensionType;"
            + "org.hswebframework.web.authorization.simple.*;org.hswebframework.web.authorization.access.*;"
            + "org.hswebframework.ezorm.core.param.**;"
            + "org.hswebframework.web.dict.*;org.hswebframework.web.i18n.*;!*");

    static {
        // Install the serializer on receive-only nodes before decoding its wire tag.
        FastSerializableAuthentication.load();
    }

    static byte[] encode(Object value, Map<String, Object> headers) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            writeValue(out, value, 0);
            writeHeaders(out, headers, 0);
        }
        return bytes.toByteArray();
    }

    private static void writeValue(ObjectOutputStream out, Object value, int depth) throws IOException {
        checkDepth(depth);
        if (value instanceof TopicPayload topicPayload) {
            out.writeByte(TOPIC_PAYLOAD);
            out.writeUTF(topicPayload.getTopic());
            writeValue(out, topicPayload.getPayload(), depth + 1);
            writeHeaders(out, topicPayload.getHeaders(), depth + 1);
        } else if (value instanceof ByteBuf buffer) {
            out.writeByte(BUFFER);
            writeBytes(out, buffer);
        } else if (value instanceof Payload payload) {
            out.writeByte(BINARY_PAYLOAD);
            writeBytes(out, payload.getBody());
        } else if (value instanceof Map<?, ?> map) {
            out.writeByte(value instanceof JSONObject ? JSON_OBJECT : MAP);
            out.writeInt(map.size());
            for (var entry : map.entrySet()) {
                writeValue(out, entry.getKey(), depth + 1);
                writeValue(out, entry.getValue(), depth + 1);
            }
        } else if (value instanceof List<?> list) {
            out.writeByte(value instanceof JSONArray ? JSON_ARRAY : LIST);
            out.writeInt(list.size());
            for (Object item : list) {
                writeValue(out, item, depth + 1);
            }
        } else if (value instanceof Set<?> set) {
            out.writeByte(SET);
            out.writeInt(set.size());
            for (Object item : set) {
                writeValue(out, item, depth + 1);
            }
        } else {
            out.writeByte(VALUE);
            SerializeUtils.writeObject(value, out);
        }
    }

    private static void writeBytes(ObjectOutputStream out, ByteBuf buffer) throws IOException {
        byte[] bytes = ByteBufUtil.getBytes(buffer);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static void writeHeaders(ObjectOutputStream out, Map<String, Object> headers, int depth) throws IOException {
        out.writeInt(headers == null ? 0 : headers.size());
        if (headers != null) {
            for (Map.Entry<String, Object> entry : headers.entrySet()) {
                out.writeUTF(entry.getKey());
                writeValue(out, entry.getValue(), depth + 1);
            }
        }
    }

    static TopicPayload decode(String topic, byte[] bytes) throws IOException {
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            in.setObjectInputFilter(FILTER);
            return TopicPayload.of(topic, readValue(in, 0), readHeaders(in, 0));
        }
    }

    private static Object readValue(ObjectInputStream in, int depth) throws IOException {
        checkDepth(depth);
        int type = in.readUnsignedByte();
        return switch (type) {
            case VALUE -> SerializeUtils.readObject(in);
            case BUFFER -> readBytes(in);
            case BINARY_PAYLOAD -> Payload.of(readBytes(in));
            case TOPIC_PAYLOAD -> TopicPayload.of(in.readUTF(), readValue(in, depth + 1), readHeaders(in, depth + 1));
            case MAP, JSON_OBJECT -> readMap(in, depth + 1, type == JSON_OBJECT);
            case LIST, JSON_ARRAY -> {
                int size = readCollectionSize(in);
                List<Object> items = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    items.add(readValue(in, depth + 1));
                }
                yield type == JSON_ARRAY ? new JSONArray(items) : items;
            }
            case SET -> {
                int size = readCollectionSize(in);
                Set<Object> items = new LinkedHashSet<>();
                for (int i = 0; i < size; i++) {
                    items.add(readValue(in, depth + 1));
                }
                yield items;
            }
            default -> throw new IOException("Unknown cluster event payload type");
        };
    }

    private static Map<?, ?> readMap(ObjectInputStream in, int depth, boolean json) throws IOException {
        int size = readCollectionSize(in);
        if (json) {
            var object = new JSONObject(true);
            for (int i = 0; i < size; i++) {
                Object key = readValue(in, depth);
                if (!(key instanceof String name)) {
                    throw new IOException("Invalid JSON object key");
                }
                object.put(name, readValue(in, depth));
            }
            return object;
        }
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < size; i++) {
            map.put(readValue(in, depth), readValue(in, depth));
        }
        return map;
    }

    private static int readCollectionSize(ObjectInputStream in) throws IOException {
        int size = in.readInt();
        if (size < 0 || size > 100_000) {
            throw new IOException("Invalid cluster event collection size");
        }
        return size;
    }

    private static void checkDepth(int depth) throws IOException {
        if (depth > MAX_DEPTH) {
            throw new IOException("Cluster event payload is too deeply nested");
        }
    }

    private static ByteBuf readBytes(ObjectInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > ClusterEventBus.MAX_FRAME_BYTES) {
            throw new IOException("Invalid cluster event buffer length");
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        // The event bus does not transfer a reference count to each of its subscribers.
        return Unpooled.unreleasableBuffer(Unpooled.wrappedBuffer(bytes));
    }

    private static Map<String, Object> readHeaders(ObjectInputStream in, int depth) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > 4096) {
            throw new IOException("Invalid cluster event header count");
        }
        Map<String, Object> headers = new LinkedHashMap<>();
        for (int i = 0; i < count; i++) {
            headers.put(in.readUTF(), readValue(in, depth + 1));
        }
        return headers;
    }
}
