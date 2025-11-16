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
package org.apache.kafka.debugger.tracing;

/**
 * Represents a node in the message lineage graph
 */
public class LineageNode {
    private final String messageId;
    private final String parentId;
    private final String topic;
    private final long timestamp;
    private final int level;

    public LineageNode(String messageId, String parentId, String topic, long timestamp, int level) {
        this.messageId = messageId;
        this.parentId = parentId;
        this.topic = topic;
        this.timestamp = timestamp;
        this.level = level;
    }

    public String getMessageId() {
        return messageId;
    }

    public String getParentId() {
        return parentId;
    }

    public String getTopic() {
        return topic;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public int getLevel() {
        return level;
    }
}
