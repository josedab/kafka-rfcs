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
package org.apache.kafka.debugger.timetravel;

import org.apache.kafka.debugger.capture.CapturedMessage;

import java.util.Map;

/**
 * Replay event for a message
 */
public class MessageEvent extends ReplayEvent {
    private final String messageId;
    private final String topic;
    private final Integer partition;
    private final Object key;
    private final Object value;
    private final Map<String, String> headers;

    public MessageEvent(CapturedMessage message) {
        super(message.getTimestamp(), "message");
        this.messageId = message.getId();
        this.topic = message.getTopic();
        this.partition = message.getPartition();
        this.key = message.getKey();
        this.value = message.getValue();
        this.headers = message.getHeaders();
    }

    public String getMessageId() {
        return messageId;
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
}
