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
package org.apache.kafka.server.namespace;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Service for metering and billing namespace resource usage.
 * Tracks CPU, memory, storage, network, and message processing metrics.
 */
public class TenantMeteringService {
    private static final Logger log = LoggerFactory.getLogger(TenantMeteringService.class);

    private final Map<String, TenantMetrics> metricsMap = new ConcurrentHashMap<>();
    private final BillingService billingService;
    private final Duration billingPeriod;

    public TenantMeteringService(BillingService billingService, Duration billingPeriod) {
        this.billingService = billingService;
        this.billingPeriod = billingPeriod;
    }

    /**
     * Records resource usage for a namespace.
     *
     * @param namespace The namespace name
     * @param usage The resource usage to record
     */
    public void recordUsage(String namespace, ResourceUsage usage) {
        TenantMetrics metrics = metricsMap.computeIfAbsent(
            namespace,
            k -> new TenantMetrics(k, billingPeriod)
        );

        metrics.addUsage(usage);

        // Check if billing threshold crossed
        if (metrics.shouldBill()) {
            log.info("Billing threshold crossed for namespace: {}", namespace);

            BillingEvent event = new BillingEvent(
                namespace,
                metrics.getAggregatedUsage(),
                metrics.getBillingPeriodStart(),
                metrics.getBillingPeriodEnd()
            );

            billingService.processBilling(event);
            metrics.resetBillingPeriod();
        }
    }

    /**
     * Generates a usage report for a namespace over a time range.
     *
     * @param namespace The namespace name
     * @param start The start of the time range
     * @param end The end of the time range
     * @return The usage report
     */
    public TenantUsageReport generateUsageReport(String namespace, Instant start, Instant end) {
        TenantMetrics metrics = metricsMap.get(namespace);
        if (metrics == null) {
            return TenantUsageReport.empty(namespace, start, end);
        }

        AggregatedUsage usage = metrics.getAggregatedUsage();

        return TenantUsageReport.builder()
            .namespace(namespace)
            .timeRangeStart(start)
            .timeRangeEnd(end)
            .cpuHours(usage.getCpuNanos() / 1_000_000_000.0 / 3600.0)
            .memoryGBHours(usage.getMemoryBytes() / 1_073_741_824.0 / 3600.0)
            .storageGBDays(usage.getStorageBytes() / 1_073_741_824.0 / 24.0)
            .networkGBTransferred(usage.getNetworkBytes() / 1_073_741_824.0)
            .messagesProcessed(usage.getMessageCount())
            .estimatedCost(calculateCost(usage))
            .build();
    }

    /**
     * Calculates the estimated cost based on resource usage.
     *
     * @param usage The aggregated usage
     * @return The estimated cost in dollars
     */
    private double calculateCost(AggregatedUsage usage) {
        // Simplified cost calculation
        // In a real implementation, this would use actual pricing models

        double cpuCost = (usage.getCpuNanos() / 1_000_000_000.0 / 3600.0) * 0.05; // $0.05 per CPU-hour
        double memoryCost = (usage.getMemoryBytes() / 1_073_741_824.0 / 3600.0) * 0.01; // $0.01 per GB-hour
        double storageCost = (usage.getStorageBytes() / 1_073_741_824.0 / 720.0) * 0.10; // $0.10 per GB-month
        double networkCost = (usage.getNetworkBytes() / 1_073_741_824.0) * 0.02; // $0.02 per GB
        double messageCost = (usage.getMessageCount() / 1_000_000.0) * 0.50; // $0.50 per million messages

        return cpuCost + memoryCost + storageCost + networkCost + messageCost;
    }

    /**
     * Metrics tracking for a single namespace.
     */
    private static class TenantMetrics {
        private final String namespace;
        private final Duration billingPeriod;

        private final AtomicLong cpuNanos = new AtomicLong(0);
        private final AtomicLong memoryBytes = new AtomicLong(0);
        private final AtomicLong storageBytes = new AtomicLong(0);
        private final AtomicLong networkBytes = new AtomicLong(0);
        private final AtomicLong messageCount = new AtomicLong(0);

        private Instant billingPeriodStart;
        private volatile Instant billingPeriodEnd;

        TenantMetrics(String namespace, Duration billingPeriod) {
            this.namespace = namespace;
            this.billingPeriod = billingPeriod;
            this.billingPeriodStart = Instant.now();
            this.billingPeriodEnd = billingPeriodStart.plus(billingPeriod);
        }

        void addUsage(ResourceUsage usage) {
            cpuNanos.addAndGet(usage.getCpuNanos());
            memoryBytes.addAndGet(usage.getMemoryBytes());
            storageBytes.set(usage.getStorageBytes()); // Storage is a point-in-time value
            networkBytes.addAndGet(usage.getNetworkBytes());
            messageCount.addAndGet(usage.getMessageCount());
        }

        boolean shouldBill() {
            return Instant.now().isAfter(billingPeriodEnd);
        }

        void resetBillingPeriod() {
            cpuNanos.set(0);
            memoryBytes.set(0);
            networkBytes.set(0);
            messageCount.set(0);

            billingPeriodStart = Instant.now();
            billingPeriodEnd = billingPeriodStart.plus(billingPeriod);
        }

        AggregatedUsage getAggregatedUsage() {
            return new AggregatedUsage(
                cpuNanos.get(),
                memoryBytes.get(),
                storageBytes.get(),
                networkBytes.get(),
                messageCount.get()
            );
        }

        Instant getBillingPeriodStart() {
            return billingPeriodStart;
        }

        Instant getBillingPeriodEnd() {
            return billingPeriodEnd;
        }
    }

    /**
     * Represents resource usage to be recorded.
     */
    public static class ResourceUsage {
        private final long cpuNanos;
        private final long memoryBytes;
        private final long storageBytes;
        private final long networkBytes;
        private final long messageCount;

        public ResourceUsage(
                long cpuNanos,
                long memoryBytes,
                long storageBytes,
                long networkBytes,
                long messageCount) {
            this.cpuNanos = cpuNanos;
            this.memoryBytes = memoryBytes;
            this.storageBytes = storageBytes;
            this.networkBytes = networkBytes;
            this.messageCount = messageCount;
        }

        public long getCpuNanos() { return cpuNanos; }
        public long getMemoryBytes() { return memoryBytes; }
        public long getStorageBytes() { return storageBytes; }
        public long getNetworkBytes() { return networkBytes; }
        public long getMessageCount() { return messageCount; }
    }

    /**
     * Aggregated usage metrics.
     */
    private static class AggregatedUsage {
        private final long cpuNanos;
        private final long memoryBytes;
        private final long storageBytes;
        private final long networkBytes;
        private final long messageCount;

        AggregatedUsage(
                long cpuNanos,
                long memoryBytes,
                long storageBytes,
                long networkBytes,
                long messageCount) {
            this.cpuNanos = cpuNanos;
            this.memoryBytes = memoryBytes;
            this.storageBytes = storageBytes;
            this.networkBytes = networkBytes;
            this.messageCount = messageCount;
        }

        public long getCpuNanos() { return cpuNanos; }
        public long getMemoryBytes() { return memoryBytes; }
        public long getStorageBytes() { return storageBytes; }
        public long getNetworkBytes() { return networkBytes; }
        public long getMessageCount() { return messageCount; }
    }

    /**
     * Billing event for a namespace.
     */
    public static class BillingEvent {
        private final String namespace;
        private final AggregatedUsage usage;
        private final Instant periodStart;
        private final Instant periodEnd;

        BillingEvent(String namespace, AggregatedUsage usage, Instant periodStart, Instant periodEnd) {
            this.namespace = namespace;
            this.usage = usage;
            this.periodStart = periodStart;
            this.periodEnd = periodEnd;
        }

        public String getNamespace() { return namespace; }
        public AggregatedUsage getUsage() { return usage; }
        public Instant getPeriodStart() { return periodStart; }
        public Instant getPeriodEnd() { return periodEnd; }
    }

    /**
     * Usage report for a namespace.
     */
    public static class TenantUsageReport {
        private final String namespace;
        private final Instant timeRangeStart;
        private final Instant timeRangeEnd;
        private final double cpuHours;
        private final double memoryGBHours;
        private final double storageGBDays;
        private final double networkGBTransferred;
        private final long messagesProcessed;
        private final double estimatedCost;

        private TenantUsageReport(Builder builder) {
            this.namespace = builder.namespace;
            this.timeRangeStart = builder.timeRangeStart;
            this.timeRangeEnd = builder.timeRangeEnd;
            this.cpuHours = builder.cpuHours;
            this.memoryGBHours = builder.memoryGBHours;
            this.storageGBDays = builder.storageGBDays;
            this.networkGBTransferred = builder.networkGBTransferred;
            this.messagesProcessed = builder.messagesProcessed;
            this.estimatedCost = builder.estimatedCost;
        }

        public static Builder builder() {
            return new Builder();
        }

        public static TenantUsageReport empty(String namespace, Instant start, Instant end) {
            return builder()
                .namespace(namespace)
                .timeRangeStart(start)
                .timeRangeEnd(end)
                .cpuHours(0)
                .memoryGBHours(0)
                .storageGBDays(0)
                .networkGBTransferred(0)
                .messagesProcessed(0)
                .estimatedCost(0)
                .build();
        }

        public String getNamespace() { return namespace; }
        public Instant getTimeRangeStart() { return timeRangeStart; }
        public Instant getTimeRangeEnd() { return timeRangeEnd; }
        public double getCpuHours() { return cpuHours; }
        public double getMemoryGBHours() { return memoryGBHours; }
        public double getStorageGBDays() { return storageGBDays; }
        public double getNetworkGBTransferred() { return networkGBTransferred; }
        public long getMessagesProcessed() { return messagesProcessed; }
        public double getEstimatedCost() { return estimatedCost; }

        public static class Builder {
            private String namespace;
            private Instant timeRangeStart;
            private Instant timeRangeEnd;
            private double cpuHours;
            private double memoryGBHours;
            private double storageGBDays;
            private double networkGBTransferred;
            private long messagesProcessed;
            private double estimatedCost;

            public Builder namespace(String namespace) {
                this.namespace = namespace;
                return this;
            }

            public Builder timeRangeStart(Instant timeRangeStart) {
                this.timeRangeStart = timeRangeStart;
                return this;
            }

            public Builder timeRangeEnd(Instant timeRangeEnd) {
                this.timeRangeEnd = timeRangeEnd;
                return this;
            }

            public Builder cpuHours(double cpuHours) {
                this.cpuHours = cpuHours;
                return this;
            }

            public Builder memoryGBHours(double memoryGBHours) {
                this.memoryGBHours = memoryGBHours;
                return this;
            }

            public Builder storageGBDays(double storageGBDays) {
                this.storageGBDays = storageGBDays;
                return this;
            }

            public Builder networkGBTransferred(double networkGBTransferred) {
                this.networkGBTransferred = networkGBTransferred;
                return this;
            }

            public Builder messagesProcessed(long messagesProcessed) {
                this.messagesProcessed = messagesProcessed;
                return this;
            }

            public Builder estimatedCost(double estimatedCost) {
                this.estimatedCost = estimatedCost;
                return this;
            }

            public TenantUsageReport build() {
                return new TenantUsageReport(this);
            }
        }
    }

    /**
     * Interface for billing service implementations.
     */
    public interface BillingService {
        void processBilling(BillingEvent event);
    }
}
