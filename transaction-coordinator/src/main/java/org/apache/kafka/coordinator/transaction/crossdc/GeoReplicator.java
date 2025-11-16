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
package org.apache.kafka.coordinator.transaction.crossdc;

import org.apache.kafka.coordinator.transaction.crossdc.HybridLogicalClock.HybridTimestamp;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Handles geo-distributed replication of transactions across datacenters.
 */
public class GeoReplicator {
    private static final long REPLICATION_TIMEOUT_MS = 10000;

    private final Map<Region, ReplicationChannel> channels;
    private final AdaptiveReplicationController controller;

    public GeoReplicator(AdaptiveReplicationController controller) {
        this.channels = new ConcurrentHashMap<>();
        this.controller = controller;
    }

    /**
     * Register a replication channel for a region.
     */
    public void registerChannel(Region region, ReplicationChannel channel) {
        channels.put(region, channel);
    }

    /**
     * Replicate a transaction to all participating regions.
     *
     * @param gtx The global transaction
     * @param commitTs The commit timestamp
     * @throws TimeoutException if replication times out
     */
    public void replicateTransaction(GlobalTransaction gtx, HybridTimestamp commitTs) throws TimeoutException {
        // Determine replication strategy based on transaction type
        ReplicationStrategy strategy = selectStrategy(gtx);

        try {
            switch (strategy) {
                case SYNCHRONOUS:
                    replicateSynchronously(gtx, commitTs);
                    break;

                case ASYNCHRONOUS:
                    replicateAsynchronously(gtx, commitTs);
                    break;

                case SEMI_SYNCHRONOUS:
                    replicateSemiSynchronously(gtx, commitTs);
                    break;
            }
        } catch (Exception e) {
            if (e instanceof TimeoutException) {
                throw (TimeoutException) e;
            }
            throw new RuntimeException("Replication failed", e);
        }
    }

    /**
     * Synchronous replication - wait for all regions.
     */
    private void replicateSynchronously(GlobalTransaction gtx, HybridTimestamp commitTs) throws Exception {
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        for (Region region : gtx.getParticipatingRegions()) {
            ReplicationChannel channel = channels.get(region);
            if (channel != null) {
                futures.add(channel.replicate(gtx, commitTs));
            }
        }

        // Wait for all regions
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .get(REPLICATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    /**
     * Asynchronous replication - fire and forget.
     */
    private void replicateAsynchronously(GlobalTransaction gtx, HybridTimestamp commitTs) {
        for (Region region : gtx.getParticipatingRegions()) {
            ReplicationChannel channel = channels.get(region);
            if (channel != null) {
                channel.replicate(gtx, commitTs)
                    .exceptionally(ex -> {
                        // Log error but don't fail
                        System.err.println("Async replication failed for region " + region + ": " + ex.getMessage());
                        return null;
                    });
            }
        }
    }

    /**
     * Semi-synchronous replication - wait for quorum.
     */
    private void replicateSemiSynchronously(GlobalTransaction gtx, HybridTimestamp commitTs) throws Exception {
        List<CompletableFuture<Void>> futures = new ArrayList<>();

        for (Region region : gtx.getParticipatingRegions()) {
            ReplicationChannel channel = channels.get(region);
            if (channel != null) {
                futures.add(channel.replicate(gtx, commitTs));
            }
        }

        // Wait for quorum
        int quorumSize = controller.calculateQuorumSize(gtx.getParticipatingRegions());
        waitForQuorum(futures, quorumSize);
    }

    /**
     * Wait for quorum of futures to complete.
     */
    private void waitForQuorum(List<CompletableFuture<Void>> futures, int quorumSize) throws Exception {
        int completed = 0;
        long deadline = System.currentTimeMillis() + REPLICATION_TIMEOUT_MS;

        while (completed < quorumSize && System.currentTimeMillis() < deadline) {
            completed = 0;
            for (CompletableFuture<Void> future : futures) {
                if (future.isDone() && !future.isCompletedExceptionally()) {
                    completed++;
                }
            }

            if (completed >= quorumSize) {
                return;
            }

            Thread.sleep(10);
        }

        if (completed < quorumSize) {
            throw new TimeoutException("Failed to achieve quorum: " + completed + " < " + quorumSize);
        }
    }

    /**
     * Select replication strategy based on transaction characteristics.
     */
    private ReplicationStrategy selectStrategy(GlobalTransaction gtx) {
        // Default to semi-synchronous for balance of consistency and performance
        return ReplicationStrategy.SEMI_SYNCHRONOUS;
    }

    /**
     * Replication strategies.
     */
    public enum ReplicationStrategy {
        /** Wait for all regions before returning */
        SYNCHRONOUS,

        /** Don't wait for any region */
        ASYNCHRONOUS,

        /** Wait for quorum of regions */
        SEMI_SYNCHRONOUS
    }

    /**
     * Channel for replicating to a specific region.
     */
    public interface ReplicationChannel {
        /**
         * Replicate a transaction to the region.
         *
         * @param gtx The global transaction
         * @param commitTs The commit timestamp
         * @return Future that completes when replication succeeds
         */
        CompletableFuture<Void> replicate(GlobalTransaction gtx, HybridTimestamp commitTs);
    }

    /**
     * Adaptive replication controller that adjusts quorum based on network conditions.
     */
    public static class AdaptiveReplicationController {
        private final LatencyMonitor latencyMonitor;
        private final AvailabilityMonitor availabilityMonitor;

        public AdaptiveReplicationController(
            LatencyMonitor latencyMonitor,
            AvailabilityMonitor availabilityMonitor
        ) {
            this.latencyMonitor = latencyMonitor;
            this.availabilityMonitor = availabilityMonitor;
        }

        /**
         * Calculate the quorum size based on current network conditions.
         *
         * @param regions The set of participating regions
         * @return The calculated quorum size
         */
        public int calculateQuorumSize(Set<Region> regions) {
            // Adjust quorum based on network conditions
            Map<Region, Double> latencies = latencyMonitor.getCurrentLatencies();
            Map<Region, Double> availabilities = availabilityMonitor.getAvailabilities();

            // Calculate effective quorum
            int minQuorum = (regions.size() / 2) + 1;
            int targetQuorum = minQuorum;

            // Increase quorum if latencies are stable
            if (isLatencyStable(latencies)) {
                targetQuorum = Math.min(regions.size() - 1, minQuorum + 1);
            }

            // Decrease quorum if availability is low
            if (hasLowAvailability(availabilities)) {
                targetQuorum = minQuorum;
            }

            return targetQuorum;
        }

        private boolean isLatencyStable(Map<Region, Double> latencies) {
            // Simple check: average latency is below threshold
            double avgLatency = latencies.values().stream()
                .mapToDouble(Double::doubleValue)
                .average()
                .orElse(Double.MAX_VALUE);
            return avgLatency < 100.0; // 100ms threshold
        }

        private boolean hasLowAvailability(Map<Region, Double> availabilities) {
            // Check if any region has low availability
            return availabilities.values().stream()
                .anyMatch(avail -> avail < 0.95); // 95% threshold
        }
    }

    /**
     * Monitors latency to different regions.
     */
    public static class LatencyMonitor {
        private final Map<Region, Double> latencies = new ConcurrentHashMap<>();

        public void recordLatency(Region region, double latencyMs) {
            latencies.put(region, latencyMs);
        }

        public Map<Region, Double> getCurrentLatencies() {
            return new ConcurrentHashMap<>(latencies);
        }
    }

    /**
     * Monitors availability of different regions.
     */
    public static class AvailabilityMonitor {
        private final Map<Region, Double> availabilities = new ConcurrentHashMap<>();

        public void recordAvailability(Region region, double availability) {
            availabilities.put(region, availability);
        }

        public Map<Region, Double> getAvailabilities() {
            return new ConcurrentHashMap<>(availabilities);
        }
    }
}
