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
package org.apache.kafka.common.network;

/**
 * Configuration for QUIC congestion control algorithms.
 * Allows tuning for different workload types.
 */
public class CongestionControlConfig {

    /**
     * Supported congestion control algorithms
     */
    public enum Algorithm {
        /**
         * Google's BBR (Bottleneck Bandwidth and RTT)
         * Best for high-bandwidth, high-latency paths (cross-DC replication)
         */
        BBR,

        /**
         * CUBIC - Default TCP-like behavior
         * Good general-purpose algorithm
         */
        CUBIC,

        /**
         * COPA - Delay-based control
         * Optimized for consistent low latency
         */
        COPA,

        /**
         * PCC - Performance-oriented Congestion Control
         * Adaptive algorithm for varying network conditions
         */
        PCC
    }

    /**
     * Workload types for auto-configuration
     */
    public enum WorkloadType {
        /**
         * Cross-datacenter replication
         * High bandwidth, high latency
         */
        CROSS_DC_REPLICATION,

        /**
         * Real-time streaming
         * Low latency priority
         */
        REAL_TIME_STREAMING,

        /**
         * Bulk data loading
         * Maximize throughput
         */
        BULK_LOAD,

        /**
         * General purpose
         * Balanced performance
         */
        GENERAL
    }

    private Algorithm algorithm;
    private int initialWindow;
    private int maxWindow;
    private int targetDelay;

    public CongestionControlConfig() {
        // Default to BBR with reasonable defaults
        this.algorithm = Algorithm.BBR;
        this.initialWindow = 1_000_000; // 1MB
        this.maxWindow = 50_000_000; // 50MB
        this.targetDelay = 10; // 10ms
    }

    /**
     * Configure for specific workload type
     */
    public void configureForWorkload(WorkloadType type) {
        switch (type) {
            case CROSS_DC_REPLICATION:
                // BBR for high-bandwidth, high-latency links
                this.algorithm = Algorithm.BBR;
                this.initialWindow = 10_000_000; // 10MB
                this.maxWindow = 100_000_000; // 100MB
                this.targetDelay = 50; // 50ms acceptable for cross-DC
                break;

            case REAL_TIME_STREAMING:
                // COPA for consistent low latency
                this.algorithm = Algorithm.COPA;
                this.initialWindow = 500_000; // 500KB
                this.maxWindow = 10_000_000; // 10MB
                this.targetDelay = 5; // 5ms target
                break;

            case BULK_LOAD:
                // CUBIC for throughput
                this.algorithm = Algorithm.CUBIC;
                this.initialWindow = 5_000_000; // 5MB
                this.maxWindow = 100_000_000; // 100MB
                this.targetDelay = 100; // Less sensitive to delay
                break;

            case GENERAL:
            default:
                // Balanced BBR configuration
                this.algorithm = Algorithm.BBR;
                this.initialWindow = 1_000_000; // 1MB
                this.maxWindow = 50_000_000; // 50MB
                this.targetDelay = 10; // 10ms
                break;
        }
    }

    // Getters and setters

    public Algorithm getAlgorithm() {
        return algorithm;
    }

    public void setAlgorithm(Algorithm algorithm) {
        this.algorithm = algorithm;
    }

    public int getInitialWindow() {
        return initialWindow;
    }

    public void setInitialWindow(int initialWindow) {
        this.initialWindow = initialWindow;
    }

    public int getMaxWindow() {
        return maxWindow;
    }

    public void setMaxWindow(int maxWindow) {
        this.maxWindow = maxWindow;
    }

    public int getTargetDelay() {
        return targetDelay;
    }

    public void setTargetDelay(int targetDelay) {
        this.targetDelay = targetDelay;
    }

    @Override
    public String toString() {
        return "CongestionControlConfig{" +
            "algorithm=" + algorithm +
            ", initialWindow=" + initialWindow +
            ", maxWindow=" + maxWindow +
            ", targetDelay=" + targetDelay +
            '}';
    }
}
