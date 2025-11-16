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
package org.apache.kafka.ebpf;

import org.apache.kafka.ebpf.events.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Unified observability system that combines eBPF kernel-level metrics
 * with application-level metrics and traces.
 */
public class UnifiedObservability {
    private static final Logger log = LoggerFactory.getLogger(UnifiedObservability.class);

    private final EBPFTraceController ebpf;
    private final Map<String, MetricValue> metrics;
    private final List<Anomaly> detectedAnomalies;

    // Counters for various metrics
    private final AtomicLong totalRequests = new AtomicLong(0);
    private final AtomicLong totalNetworkBytes = new AtomicLong(0);
    private final AtomicLong tcpRetransmissions = new AtomicLong(0);
    private final AtomicLong syscallCount = new AtomicLong(0);

    // Thresholds for anomaly detection
    private static final double RETRANS_RATE_THRESHOLD = 0.01; // 1%
    private static final long HIGH_SYSCALL_RATE = 100000; // Per second

    public UnifiedObservability(EBPFTraceController ebpf) {
        this.ebpf = ebpf;
        this.metrics = new ConcurrentHashMap<>();
        this.detectedAnomalies = Collections.synchronizedList(new ArrayList<>());

        // Register event handlers
        setupEventHandlers();
    }

    /**
     * Setup handlers for different event types.
     */
    private void setupEventHandlers() {
        // Handle request events
        ebpf.registerEventHandler(KafkaRequestEvent.class, this::handleRequestEvent);

        // Handle network events
        ebpf.registerEventHandler(NetworkEvent.class, this::handleNetworkEvent);

        // Handle performance events
        ebpf.registerEventHandler(PerformanceEvent.class, this::handlePerformanceEvent);
    }

    /**
     * Export all metrics in a unified format.
     *
     * @return Map of metric names to values
     */
    public Map<String, Number> exportMetrics() {
        Map<String, Number> allMetrics = new HashMap<>();

        // Get eBPF kernel-level metrics
        Map<String, Number> ebpfMetrics = ebpf.getMetrics();
        ebpfMetrics.forEach((key, value) ->
            allMetrics.put("ebpf." + key, value)
        );

        // Add application-level metrics
        allMetrics.put("requests.total", totalRequests.get());
        allMetrics.put("network.bytes.total", totalNetworkBytes.get());
        allMetrics.put("network.retransmissions", tcpRetransmissions.get());
        allMetrics.put("syscalls.total", syscallCount.get());

        // Add custom metrics
        metrics.forEach((key, value) ->
            allMetrics.put("custom." + key, value.getValue())
        );

        return allMetrics;
    }

    /**
     * Generate a flame graph from performance profiling data.
     *
     * @param period The time period to analyze
     * @return Flame graph representation
     */
    public FlameGraph generateFlameGraph(Duration period) {
        log.info("Generating flame graph for period: {}", period);

        // In a real implementation:
        // 1. Collect all stack traces from the specified period
        // 2. Fold stack traces and count occurrences
        // 3. Build flame graph structure

        return new FlameGraph(new HashMap<>());
    }

    /**
     * Detect performance anomalies using eBPF data.
     *
     * @return List of detected anomalies
     */
    public List<Anomaly> detectAnomalies() {
        List<Anomaly> anomalies = new ArrayList<>(detectedAnomalies);

        // Check for high TCP retransmission rate
        long totalBytes = totalNetworkBytes.get();
        long retrans = tcpRetransmissions.get();
        if (totalBytes > 0) {
            double retransRate = (double) retrans / totalBytes;
            if (retransRate > RETRANS_RATE_THRESHOLD) {
                anomalies.add(new Anomaly(
                    "High TCP retransmission rate: " + String.format("%.2f%%", retransRate * 100),
                    Severity.ERROR,
                    System.currentTimeMillis()
                ));
            }
        }

        // Check for high syscall rate
        long syscalls = syscallCount.get();
        if (syscalls > HIGH_SYSCALL_RATE) {
            anomalies.add(new Anomaly(
                "High syscall rate detected: " + syscalls + "/s",
                Severity.WARNING,
                System.currentTimeMillis()
            ));
        }

        return anomalies;
    }

    /**
     * Record a custom metric.
     */
    public void recordMetric(String name, Number value) {
        metrics.put(name, new MetricValue(value, System.currentTimeMillis()));
    }

    /**
     * Get the retransmission rate.
     */
    public double getRetransmissionRate() {
        long totalBytes = totalNetworkBytes.get();
        if (totalBytes == 0) {
            return 0.0;
        }
        return (double) tcpRetransmissions.get() / totalBytes;
    }

    /**
     * Get the current syscall rate.
     */
    public long getSyscallRate() {
        return syscallCount.get();
    }

    private void handleRequestEvent(KafkaRequestEvent event) {
        totalRequests.incrementAndGet();

        // Record request metrics
        recordMetric(
            "request.api_" + event.getApiKey() + ".count",
            totalRequests.get()
        );

        log.trace("Processed request event: {}", event);
    }

    private void handleNetworkEvent(NetworkEvent event) {
        totalNetworkBytes.addAndGet(event.getBytes());

        // Track bytes by direction
        String directionKey = "network.bytes." + event.getDirection().name().toLowerCase();
        MetricValue existing = metrics.get(directionKey);
        long newValue = event.getBytes() + (existing != null ? existing.getValue().longValue() : 0);
        recordMetric(directionKey, newValue);

        log.trace("Processed network event: {}", event);
    }

    private void handlePerformanceEvent(PerformanceEvent event) {
        // Track stack traces for flame graph generation
        // In a real implementation, this would store stack traces
        // for later analysis and flame graph generation

        log.trace("Processed performance event: {}", event);
    }

    /**
     * Represents an anomaly detected in the system.
     */
    public static class Anomaly {
        private final String description;
        private final Severity severity;
        private final long timestamp;

        public Anomaly(String description, Severity severity, long timestamp) {
            this.description = description;
            this.severity = severity;
            this.timestamp = timestamp;
        }

        public String getDescription() {
            return description;
        }

        public Severity getSeverity() {
            return severity;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @Override
        public String toString() {
            return "Anomaly{" +
                   "description='" + description + '\'' +
                   ", severity=" + severity +
                   ", timestamp=" + timestamp +
                   '}';
        }
    }

    /**
     * Severity levels for anomalies.
     */
    public enum Severity {
        INFO,
        WARNING,
        ERROR,
        CRITICAL
    }

    /**
     * A metric value with timestamp.
     */
    private static class MetricValue {
        private final Number value;
        private final long timestamp;

        MetricValue(Number value, long timestamp) {
            this.value = value;
            this.timestamp = timestamp;
        }

        public Number getValue() {
            return value;
        }

        public long getTimestamp() {
            return timestamp;
        }
    }

    /**
     * Represents a flame graph.
     */
    public static class FlameGraph {
        private final Map<String, Long> samples;

        public FlameGraph(Map<String, Long> samples) {
            this.samples = samples;
        }

        public Map<String, Long> getSamples() {
            return samples;
        }

        /**
         * Export flame graph in SVG format.
         */
        public String toSVG() {
            // In a real implementation, generate SVG flame graph
            return "<svg><!-- Flame graph visualization --></svg>";
        }
    }
}
