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

package org.apache.kafka.clients.consumer;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.semconv.incubating.MessagingIncubatingAttributes;

import org.apache.kafka.clients.KafkaOpenTelemetry;
import org.apache.kafka.common.ClusterResource;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Consumer interceptor that adds OpenTelemetry distributed tracing to Kafka consumers.
 * <p>
 * This interceptor:
 * <ul>
 *   <li>Extracts W3C trace context from record headers</li>
 *   <li>Creates consumer spans linked to producer spans</li>
 *   <li>Records message processing attributes (topic, partition, offset)</li>
 *   <li>Enables end-to-end distributed tracing</li>
 * </ul>
 * <p>
 * To enable, add to consumer config:
 * <pre>
 * props.put(ConsumerConfig.INTERCEPTOR_CLASSES_CONFIG,
 *     "org.apache.kafka.clients.consumer.OpenTelemetryConsumerInterceptor");
 * </pre>
 */
public class OpenTelemetryConsumerInterceptor<K, V> implements ConsumerInterceptor<K, V> {

    private static final Logger log = LoggerFactory.getLogger(OpenTelemetryConsumerInterceptor.class);

    private Tracer tracer;
    private TextMapPropagator propagator;

    @Override
    public void configure(Map<String, ?> configs) {
        try {
            this.tracer = KafkaOpenTelemetry.getTracer();
            this.propagator = KafkaOpenTelemetry.get()
                .getPropagators()
                .getTextMapPropagator();
            log.debug("OpenTelemetryConsumerInterceptor configured");
        } catch (Exception e) {
            log.warn("Failed to configure OpenTelemetry consumer interceptor", e);
        }
    }

    @Override
    public ConsumerRecords<K, V> onConsume(ConsumerRecords<K, V> records) {
        if (tracer == null || records.isEmpty()) {
            return records;
        }

        try {
            // Create a batch span for the poll operation
            Span batchSpan = tracer.spanBuilder("kafka.consumer.poll")
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_SYSTEM, "kafka")
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_OPERATION_TYPE, "receive")
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_BATCH_MESSAGE_COUNT, records.count())
                .startSpan();

            try {
                // Process each record and create individual spans
                for (ConsumerRecord<K, V> record : records) {
                    createRecordSpan(record, batchSpan);
                }

                batchSpan.setStatus(StatusCode.OK);
            } catch (Exception e) {
                batchSpan.recordException(e);
                batchSpan.setStatus(StatusCode.ERROR, e.getMessage());
                throw e;
            } finally {
                batchSpan.end();
            }

            return records;

        } catch (Exception e) {
            log.warn("Error in OpenTelemetry consumer interceptor onConsume", e);
            return records;
        }
    }

    @Override
    public void onCommit(Map<TopicPartition, OffsetAndMetadata> offsets) {
        if (tracer == null || offsets.isEmpty()) {
            return;
        }

        try {
            // Create a span for the commit operation
            Span commitSpan = tracer.spanBuilder("kafka.consumer.commit")
                .setSpanKind(SpanKind.INTERNAL)
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_SYSTEM, "kafka")
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_OPERATION_TYPE, "commit")
                .setAttribute("messaging.kafka.partitions_count", offsets.size())
                .startSpan();

            try {
                // Add offset information
                offsets.forEach((partition, offsetMetadata) -> {
                    commitSpan.addEvent("offset.commit",
                        io.opentelemetry.api.common.Attributes.of(
                            io.opentelemetry.api.common.AttributeKey.stringKey("topic"), partition.topic(),
                            io.opentelemetry.api.common.AttributeKey.longKey("partition"), (long) partition.partition(),
                            io.opentelemetry.api.common.AttributeKey.longKey("offset"), offsetMetadata.offset()
                        ));
                });

                commitSpan.setStatus(StatusCode.OK);
            } catch (Exception e) {
                commitSpan.recordException(e);
                commitSpan.setStatus(StatusCode.ERROR, e.getMessage());
            } finally {
                commitSpan.end();
            }

        } catch (Exception e) {
            log.warn("Error in OpenTelemetry consumer interceptor onCommit", e);
        }
    }

    @Override
    public void close() {
        // No cleanup needed
    }

    @Override
    public void onPartitionUpdate(ClusterResource clusterResource) {
        // No-op for OpenTelemetry
    }

    private void createRecordSpan(ConsumerRecord<K, V> record, Span parentSpan) {
        try {
            // Extract trace context from record headers
            Context extractedContext = propagator.extract(
                Context.current(),
                record.headers(),
                new HeadersGetter()
            );

            // Create a span for this record, linked to the producer span
            Span recordSpan = tracer.spanBuilder("kafka.consumer.process")
                .setParent(extractedContext)
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_SYSTEM, "kafka")
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_DESTINATION_NAME, record.topic())
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_OPERATION_TYPE, "process")
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_DESTINATION_PARTITION_ID,
                    String.valueOf(record.partition()))
                .setAttribute("messaging.kafka.offset", record.offset())
                .setAttribute("messaging.kafka.timestamp", record.timestamp())
                .startSpan();

            if (record.key() != null) {
                recordSpan.setAttribute(MessagingIncubatingAttributes.MESSAGING_KAFKA_MESSAGE_KEY,
                    String.valueOf(record.key()));
            }

            // Link to parent batch span
            SpanContext parentContext = parentSpan.getSpanContext();
            if (parentContext.isValid()) {
                recordSpan.addEvent("received_in_batch");
            }

            recordSpan.setStatus(StatusCode.OK);
            recordSpan.end();

        } catch (Exception e) {
            log.warn("Error creating record span", e);
        }
    }

    /**
     * TextMapGetter for extracting trace context from Kafka headers.
     */
    private static class HeadersGetter implements TextMapPropagator.Getter<Headers> {
        @Override
        public Iterable<String> keys(Headers headers) {
            return () -> {
                java.util.List<String> keys = new java.util.ArrayList<>();
                headers.forEach(header -> keys.add(header.key()));
                return keys.iterator();
            };
        }

        @Override
        public String get(Headers headers, String key) {
            if (headers == null || key == null) {
                return null;
            }

            Header header = headers.lastHeader(key);
            if (header == null || header.value() == null) {
                return null;
            }

            return new String(header.value(), StandardCharsets.UTF_8);
        }
    }
}
