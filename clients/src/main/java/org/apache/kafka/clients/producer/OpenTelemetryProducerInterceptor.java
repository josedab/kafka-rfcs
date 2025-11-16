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

package org.apache.kafka.clients.producer;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.semconv.incubating.MessagingIncubatingAttributes;

import org.apache.kafka.clients.KafkaOpenTelemetry;
import org.apache.kafka.common.ClusterResource;
import org.apache.kafka.common.header.Headers;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Producer interceptor that adds OpenTelemetry distributed tracing to Kafka producers.
 * <p>
 * This interceptor:
 * <ul>
 *   <li>Creates a span for each producer send operation</li>
 *   <li>Injects W3C trace context into record headers</li>
 *   <li>Records send success/failure with span status</li>
 *   <li>Captures messaging attributes (topic, partition, offset)</li>
 * </ul>
 * <p>
 * To enable, add to producer config:
 * <pre>
 * props.put(ProducerConfig.INTERCEPTOR_CLASSES_CONFIG,
 *     "org.apache.kafka.clients.producer.OpenTelemetryProducerInterceptor");
 * </pre>
 */
public class OpenTelemetryProducerInterceptor<K, V> implements ProducerInterceptor<K, V> {

    private static final Logger log = LoggerFactory.getLogger(OpenTelemetryProducerInterceptor.class);

    private Tracer tracer;
    private TextMapPropagator propagator;
    private final Map<ProducerRecord<K, V>, Span> spans = new ConcurrentHashMap<>();

    @Override
    public void configure(Map<String, ?> configs) {
        try {
            this.tracer = KafkaOpenTelemetry.getTracer();
            this.propagator = KafkaOpenTelemetry.get()
                .getPropagators()
                .getTextMapPropagator();
            log.debug("OpenTelemetryProducerInterceptor configured");
        } catch (Exception e) {
            log.warn("Failed to configure OpenTelemetry producer interceptor", e);
        }
    }

    @Override
    public ProducerRecord<K, V> onSend(ProducerRecord<K, V> record) {
        if (tracer == null) {
            return record;
        }

        try {
            // Create producer span
            Span span = tracer.spanBuilder("kafka.producer.send")
                .setSpanKind(SpanKind.PRODUCER)
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_SYSTEM, "kafka")
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_DESTINATION_NAME, record.topic())
                .setAttribute(MessagingIncubatingAttributes.MESSAGING_OPERATION_TYPE, "send")
                .startSpan();

            if (record.partition() != null) {
                span.setAttribute(MessagingIncubatingAttributes.MESSAGING_DESTINATION_PARTITION_ID,
                    String.valueOf(record.partition()));
            }

            if (record.key() != null) {
                span.setAttribute(MessagingIncubatingAttributes.MESSAGING_KAFKA_MESSAGE_KEY,
                    String.valueOf(record.key()));
            }

            // Store span for later completion in onAcknowledgement
            spans.put(record, span);

            // Inject trace context into record headers
            try (Scope scope = span.makeCurrent()) {
                propagator.inject(Context.current(), record.headers(), new HeadersSetter());
            }

            return record;

        } catch (Exception e) {
            log.warn("Error in OpenTelemetry producer interceptor onSend", e);
            return record;
        }
    }

    @Override
    public void onAcknowledgement(RecordMetadata metadata, Exception exception) {
        if (tracer == null) {
            return;
        }

        try {
            // Find the span for this record - this is a limitation of the interceptor API
            // In a real implementation, we'd need a better way to correlate spans with acknowledgements
            Span span = findSpanForMetadata(metadata);
            if (span == null) {
                return;
            }

            if (exception != null) {
                span.recordException(exception);
                span.setStatus(StatusCode.ERROR, exception.getMessage());
            } else {
                span.setAttribute(MessagingIncubatingAttributes.MESSAGING_KAFKA_DESTINATION_PARTITION,
                    metadata.partition());
                span.setAttribute("messaging.kafka.offset", metadata.offset());
                span.setAttribute("messaging.kafka.timestamp", metadata.timestamp());
                span.setStatus(StatusCode.OK);
            }

            span.end();

        } catch (Exception e) {
            log.warn("Error in OpenTelemetry producer interceptor onAcknowledgement", e);
        }
    }

    @Override
    public void close() {
        // Clean up any remaining spans
        spans.values().forEach(span -> {
            span.setStatus(StatusCode.ERROR, "Producer closed before acknowledgement");
            span.end();
        });
        spans.clear();
    }

    @Override
    public void onPartitionUpdate(ClusterResource clusterResource) {
        // No-op for OpenTelemetry
    }

    private Span findSpanForMetadata(RecordMetadata metadata) {
        // This is a simplified approach - in production, we'd need a more sophisticated
        // correlation mechanism based on topic, partition, and sequence
        for (Map.Entry<ProducerRecord<K, V>, Span> entry : spans.entrySet()) {
            ProducerRecord<K, V> record = entry.getKey();
            if (record.topic().equals(metadata.topic()) &&
                (record.partition() == null || record.partition() == metadata.partition())) {
                spans.remove(record);
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * TextMapSetter for injecting trace context into Kafka headers.
     */
    private static class HeadersSetter implements TextMapPropagator.Setter<Headers> {
        @Override
        public void set(Headers headers, String key, String value) {
            if (headers != null && key != null && value != null) {
                headers.remove(key);
                headers.add(key, value.getBytes(StandardCharsets.UTF_8));
            }
        }
    }
}
