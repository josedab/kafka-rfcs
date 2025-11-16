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

import org.apache.kafka.clients.consumer.ConsumerInterceptor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerInterceptor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Interceptor that captures messages for debugging purposes
 */
public class MessageCaptureInterceptor implements
        ProducerInterceptor<Object, Object>,
        ConsumerInterceptor<Object, Object> {

    private TimeSeriesWriter writer;
    private boolean debugMode;
    private String applicationId;
    private String consumerGroupId;

    private static final String HEADER_MESSAGE_ID = "X-Debug-Message-Id";
    private static final String HEADER_PARENT_ID = "X-Debug-Parent-Id";
    private static final ThreadLocal<String> currentMessageId = new ThreadLocal<>();

    @Override
    public void configure(Map<String, ?> configs) {
        this.debugMode = Boolean.parseBoolean(
            configs.getOrDefault("debug.enabled", "false").toString()
        );
        this.applicationId = configs.getOrDefault("application.id", "unknown").toString();
        this.consumerGroupId = configs.getOrDefault("group.id", "unknown").toString();

        if (debugMode) {
            Map<String, Object> writerConfig = new HashMap<>();
            writerConfig.put("storage.type", configs.getOrDefault("debug.storage.type", "clickhouse"));
            writerConfig.put("storage.url", configs.getOrDefault("debug.storage.url", "localhost:8123"));
            this.writer = new TimeSeriesWriter(writerConfig);
        }
    }

    @Override
    public ProducerRecord<Object, Object> onSend(ProducerRecord<Object, Object> record) {
        if (!debugMode) {
            return record;
        }

        try {
            // Generate message ID
            String messageId = UUID.randomUUID().toString();
            String parentId = currentMessageId.get();

            // Create context
            Map<String, Object> context = new HashMap<>();
            context.put("producerId", applicationId);
            context.put("parentId", parentId);
            context.put("type", "produce");

            // Capture message
            CapturedMessage captured = new CapturedMessage(
                messageId,
                record.topic(),
                record.partition(),
                record.key(),
                record.value(),
                record.headers(),
                System.currentTimeMillis(),
                Thread.currentThread().getStackTrace(),
                context
            );

            // Add tracing headers
            record.headers().add(HEADER_MESSAGE_ID, messageId.getBytes(StandardCharsets.UTF_8));
            if (parentId != null) {
                record.headers().add(HEADER_PARENT_ID, parentId.getBytes(StandardCharsets.UTF_8));
            }

            // Write to storage asynchronously
            writer.writeAsync(captured);

        } catch (Exception e) {
            // Don't fail the message send if debug capture fails
            System.err.println("Failed to capture message for debugging: " + e.getMessage());
        }

        return record;
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        // Record acknowledgement event
        if (debugMode && metadata != null) {
            writer.writeAckEvent(metadata, exception);
        }
    }

    @Override
    public ConsumerRecords<Object, Object> onConsume(ConsumerRecords<Object, Object> records) {
        if (!debugMode) {
            return records;
        }

        try {
            for (ConsumerRecord<Object, Object> record : records) {
                // Extract message ID from headers
                String messageId = extractHeader(record, HEADER_MESSAGE_ID);
                String parentId = extractHeader(record, HEADER_PARENT_ID);

                // Set current message ID for correlation
                if (messageId != null) {
                    currentMessageId.set(messageId);
                }

                // Create consumption event
                Map<String, Object> context = new HashMap<>();
                context.put("consumerGroupId", consumerGroupId);
                context.put("applicationId", applicationId);
                context.put("offset", record.offset());
                context.put("type", "consume");
                context.put("messageId", messageId);
                context.put("parentId", parentId);

                ConsumptionEvent event = new ConsumptionEvent(
                    messageId,
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    System.currentTimeMillis(),
                    consumerGroupId,
                    applicationId
                );

                writer.writeAsync(event);
            }
        } catch (Exception e) {
            System.err.println("Failed to capture consumption event: " + e.getMessage());
        }

        return records;
    }

    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        if (debugMode) {
            writer.writeCommitEvent(offsets);
        }
        currentMessageId.remove(); // Clean up thread local
    }

    @Override
    public void close() {
        if (writer != null) {
            writer.close();
        }
    }

    private String extractHeader(ConsumerRecord<Object, Object> record, String headerKey) {
        Header header = record.headers().lastHeader(headerKey);
        if (header != null) {
            return new String(header.value(), StandardCharsets.UTF_8);
        }
        return null;
    }

    /**
     * Get the parent message ID for correlation
     */
    private String getParentId() {
        return currentMessageId.get();
    }
}
