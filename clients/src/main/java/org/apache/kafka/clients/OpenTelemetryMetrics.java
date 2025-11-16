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

package org.apache.kafka.clients;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.LongUpDownCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableDoubleMeasurement;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * OpenTelemetry metrics for Kafka clients and brokers.
 * <p>
 * This class provides a unified metrics interface using OpenTelemetry that replaces
 * the traditional JMX-based metrics. It supports:
 * <ul>
 *   <li>Counters for cumulative values (messages sent, bytes received)</li>
 *   <li>Histograms for distributions (request latency, message size)</li>
 *   <li>Gauges for point-in-time values (active connections, partition count)</li>
 *   <li>UpDownCounters for values that can increase or decrease (connection count)</li>
 * </ul>
 * <p>
 * All metrics are exported via OTLP to configured backends (Prometheus, Jaeger, etc.).
 */
public class OpenTelemetryMetrics {

    private static final Logger log = LoggerFactory.getLogger(OpenTelemetryMetrics.class);

    /**
     * Producer metrics for tracking producer operations.
     */
    public static class ProducerMetrics {
        private final LongCounter messagesProduced;
        private final LongCounter bytesProduced;
        private final DoubleHistogram produceLatency;
        private final DoubleHistogram recordSize;
        private final LongCounter produceErrors;

        public ProducerMetrics(Meter meter, String clientId) {
            Attributes baseAttributes = Attributes.of(
                AttributeKey.stringKey("client.id"), clientId
            );

            this.messagesProduced = meter.counterBuilder("kafka.producer.messages")
                .setDescription("Total number of messages produced")
                .setUnit("messages")
                .build();

            this.bytesProduced = meter.counterBuilder("kafka.producer.bytes")
                .setDescription("Total bytes produced")
                .setUnit("bytes")
                .build();

            this.produceLatency = meter.histogramBuilder("kafka.producer.latency")
                .setDescription("Producer send latency in milliseconds")
                .setUnit("ms")
                .build();

            this.recordSize = meter.histogramBuilder("kafka.producer.record.size")
                .setDescription("Size of produced records in bytes")
                .setUnit("bytes")
                .build();

            this.produceErrors = meter.counterBuilder("kafka.producer.errors")
                .setDescription("Total number of producer errors")
                .setUnit("errors")
                .build();
        }

        public void recordSend(String topic, int bytes, long latencyMs) {
            Attributes attributes = Attributes.of(
                AttributeKey.stringKey("topic"), topic
            );
            messagesProduced.add(1, attributes);
            bytesProduced.add(bytes, attributes);
            produceLatency.record(latencyMs, attributes);
            recordSize.record(bytes, attributes);
        }

        public void recordError(String topic, String errorType) {
            Attributes attributes = Attributes.of(
                AttributeKey.stringKey("topic"), topic,
                AttributeKey.stringKey("error.type"), errorType
            );
            produceErrors.add(1, attributes);
        }
    }

    /**
     * Consumer metrics for tracking consumer operations.
     */
    public static class ConsumerMetrics {
        private final LongCounter messagesConsumed;
        private final LongCounter bytesConsumed;
        private final DoubleHistogram pollLatency;
        private final DoubleHistogram recordLag;
        private final LongCounter commitCount;
        private final LongCounter commitErrors;

        public ConsumerMetrics(Meter meter, String clientId, String groupId) {
            this.messagesConsumed = meter.counterBuilder("kafka.consumer.messages")
                .setDescription("Total number of messages consumed")
                .setUnit("messages")
                .build();

            this.bytesConsumed = meter.counterBuilder("kafka.consumer.bytes")
                .setDescription("Total bytes consumed")
                .setUnit("bytes")
                .build();

            this.pollLatency = meter.histogramBuilder("kafka.consumer.poll.latency")
                .setDescription("Consumer poll latency in milliseconds")
                .setUnit("ms")
                .build();

            this.recordLag = meter.histogramBuilder("kafka.consumer.lag")
                .setDescription("Consumer lag in number of records")
                .setUnit("records")
                .build();

            this.commitCount = meter.counterBuilder("kafka.consumer.commits")
                .setDescription("Total number of offset commits")
                .setUnit("commits")
                .build();

            this.commitErrors = meter.counterBuilder("kafka.consumer.commit.errors")
                .setDescription("Total number of commit errors")
                .setUnit("errors")
                .build();
        }

        public void recordPoll(String topic, int messageCount, int bytes, long latencyMs) {
            Attributes attributes = Attributes.of(
                AttributeKey.stringKey("topic"), topic
            );
            messagesConsumed.add(messageCount, attributes);
            bytesConsumed.add(bytes, attributes);
            pollLatency.record(latencyMs, attributes);
        }

        public void recordLag(String topic, int partition, long lag) {
            Attributes attributes = Attributes.of(
                AttributeKey.stringKey("topic"), topic,
                AttributeKey.longKey("partition"), (long) partition
            );
            recordLag.record(lag, attributes);
        }

        public void recordCommit(boolean success) {
            if (success) {
                commitCount.add(1);
            } else {
                commitErrors.add(1);
            }
        }
    }

    /**
     * Broker metrics for tracking broker operations.
     */
    public static class BrokerMetrics {
        private final LongCounter messagesIn;
        private final LongCounter messagesOut;
        private final LongCounter bytesIn;
        private final LongCounter bytesOut;
        private final DoubleHistogram requestLatency;
        private final LongUpDownCounter activeConnections;
        private final AtomicLong partitionCount = new AtomicLong(0);
        private final AtomicLong underReplicatedPartitions = new AtomicLong(0);

        public BrokerMetrics(Meter meter, int brokerId) {
            Attributes baseAttributes = Attributes.of(
                AttributeKey.longKey("broker.id"), (long) brokerId
            );

            this.messagesIn = meter.counterBuilder("kafka.broker.messages.in")
                .setDescription("Total messages received by broker")
                .setUnit("messages")
                .build();

            this.messagesOut = meter.counterBuilder("kafka.broker.messages.out")
                .setDescription("Total messages sent by broker")
                .setUnit("messages")
                .build();

            this.bytesIn = meter.counterBuilder("kafka.broker.bytes.in")
                .setDescription("Total bytes received by broker")
                .setUnit("bytes")
                .build();

            this.bytesOut = meter.counterBuilder("kafka.broker.bytes.out")
                .setDescription("Total bytes sent by broker")
                .setUnit("bytes")
                .build();

            this.requestLatency = meter.histogramBuilder("kafka.broker.request.latency")
                .setDescription("Broker request processing latency")
                .setUnit("ms")
                .build();

            this.activeConnections = meter.upDownCounterBuilder("kafka.broker.connections")
                .setDescription("Active client connections")
                .setUnit("connections")
                .build();

            // Register gauge for partition count
            meter.gaugeBuilder("kafka.broker.partitions")
                .setDescription("Number of partitions on broker")
                .setUnit("partitions")
                .buildWithCallback(measurement ->
                    measurement.record(partitionCount.get(), baseAttributes));

            // Register gauge for under-replicated partitions
            meter.gaugeBuilder("kafka.broker.under_replicated_partitions")
                .setDescription("Number of under-replicated partitions")
                .setUnit("partitions")
                .buildWithCallback(measurement ->
                    measurement.record(underReplicatedPartitions.get(), baseAttributes));
        }

        public void recordRequest(String apiKey, long latencyMs, long bytesIn, long bytesOut) {
            Attributes attributes = Attributes.of(
                AttributeKey.stringKey("api.key"), apiKey
            );

            this.messagesIn.add(1, attributes);
            this.bytesIn.add(bytesIn, attributes);
            this.bytesOut.add(bytesOut, attributes);
            this.requestLatency.record(latencyMs, attributes);
        }

        public void connectionOpened() {
            activeConnections.add(1);
        }

        public void connectionClosed() {
            activeConnections.add(-1);
        }

        public void setPartitionCount(long count) {
            partitionCount.set(count);
        }

        public void setUnderReplicatedPartitions(long count) {
            underReplicatedPartitions.set(count);
        }
    }

    /**
     * Network metrics for tracking network I/O.
     */
    public static class NetworkMetrics {
        private final LongCounter requestsTotal;
        private final DoubleHistogram requestSize;
        private final DoubleHistogram responseSize;
        private final LongCounter networkErrors;

        public NetworkMetrics(Meter meter) {
            this.requestsTotal = meter.counterBuilder("kafka.network.requests")
                .setDescription("Total network requests")
                .setUnit("requests")
                .build();

            this.requestSize = meter.histogramBuilder("kafka.network.request.size")
                .setDescription("Network request size in bytes")
                .setUnit("bytes")
                .build();

            this.responseSize = meter.histogramBuilder("kafka.network.response.size")
                .setDescription("Network response size in bytes")
                .setUnit("bytes")
                .build();

            this.networkErrors = meter.counterBuilder("kafka.network.errors")
                .setDescription("Total network errors")
                .setUnit("errors")
                .build();
        }

        public void recordRequest(int requestSize, int responseSize) {
            requestsTotal.add(1);
            this.requestSize.record(requestSize);
            this.responseSize.record(responseSize);
        }

        public void recordError(String errorType) {
            Attributes attributes = Attributes.of(
                AttributeKey.stringKey("error.type"), errorType
            );
            networkErrors.add(1, attributes);
        }
    }
}
