/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.debugger.capture;

import org.apache.kafka.common.header.Headers;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Represents a captured message with debugging context
 */
public class CapturedMessage {
    private final String id;
    private final String topic;
    private final Integer partition;
    private final Object key;
    private final Object value;
    private final Map<String, String> headers;
    private final long timestamp;
    private final String[] stackTrace;
    private final Map<String, Object> context;
    private final String producerId;
    private final String parentId;

    public CapturedMessage(
            String id,
            String topic,
            Integer partition,
            Object key,
            Object value,
            Headers headers,
            long timestamp,
            StackTraceElement[] stackTrace,
            Map<String, Object> context) {
        this.id = id;
        this.topic = topic;
        this.partition = partition;
        this.key = key;
        this.value = value;
        this.headers = convertHeaders(headers);
        this.timestamp = timestamp;
        this.stackTrace = convertStackTrace(stackTrace);
        this.context = context;
        this.producerId = (String) context.getOrDefault("producerId", "unknown");
        this.parentId = (String) context.getOrDefault("parentId", null);
    }

    private Map<String, String> convertHeaders(Headers headers) {
        Map<String, String> result = new HashMap<>();
        if (headers != null) {
            headers.forEach(header -> {
                result.put(header.key(), new String(header.value()));
            });
        }
        return result;
    }

    private String[] convertStackTrace(StackTraceElement[] stackTrace) {
        if (stackTrace == null) return new String[0];
        String[] result = new String[Math.min(stackTrace.length, 10)]; // Limit to 10 frames
        for (int i = 0; i < result.length; i++) {
            result[i] = stackTrace[i].toString();
        }
        return result;
    }

    public String getId() {
        return id;
    }

    public String getTopic() {
        return topic;
    }

    public Integer getPartition() {
        return partition;
    }

    public Object getKey() {
        return key;
    }

    public Object getValue() {
        return value;
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String[] getStackTrace() {
        return stackTrace;
    }

    public Map<String, Object> getContext() {
        return context;
    }

    public String getProducerId() {
        return producerId;
    }

    public String getParentId() {
        return parentId;
    }
}
