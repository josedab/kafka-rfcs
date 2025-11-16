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

/**
 * Represents a message consumption event
 */
public class ConsumptionEvent {
    private final String messageId;
    private final String topic;
    private final int partition;
    private final long offset;
    private final long timestamp;
    private final String consumerGroupId;
    private final String applicationId;

    public ConsumptionEvent(
            String messageId,
            String topic,
            int partition,
            long offset,
            long timestamp,
            String consumerGroupId,
            String applicationId) {
        this.messageId = messageId;
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.timestamp = timestamp;
        this.consumerGroupId = consumerGroupId;
        this.applicationId = applicationId;
    }

    public String getMessageId() {
        return messageId;
    }

    public String getTopic() {
        return topic;
    }

    public int getPartition() {
        return partition;
    }

    public long getOffset() {
        return offset;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getConsumerGroupId() {
        return consumerGroupId;
    }

    public String getApplicationId() {
        return applicationId;
    }
}
