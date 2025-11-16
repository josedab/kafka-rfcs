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

import java.util.ArrayList;
import java.util.List;

/**
 * Configuration for cross-datacenter transactions.
 */
public class CrossDCConfig {
    private boolean enabled;
    private List<RegionConfig> regions;
    private ConsensusConfig consensus;
    private TimingConfig timing;
    private ConflictResolutionConfig conflictResolution;
    private ReplicationConfig replication;
    private FailoverConfig failover;

    public CrossDCConfig() {
        this.enabled = false;
        this.regions = new ArrayList<>();
        this.consensus = new ConsensusConfig();
        this.timing = new TimingConfig();
        this.conflictResolution = new ConflictResolutionConfig();
        this.replication = new ReplicationConfig();
        this.failover = new FailoverConfig();
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public List<RegionConfig> getRegions() {
        return regions;
    }

    public void setRegions(List<RegionConfig> regions) {
        this.regions = regions;
    }

    public ConsensusConfig getConsensus() {
        return consensus;
    }

    public void setConsensus(ConsensusConfig consensus) {
        this.consensus = consensus;
    }

    public TimingConfig getTiming() {
        return timing;
    }

    public void setTiming(TimingConfig timing) {
        this.timing = timing;
    }

    public ConflictResolutionConfig getConflictResolution() {
        return conflictResolution;
    }

    public void setConflictResolution(ConflictResolutionConfig conflictResolution) {
        this.conflictResolution = conflictResolution;
    }

    public ReplicationConfig getReplication() {
        return replication;
    }

    public void setReplication(ReplicationConfig replication) {
        this.replication = replication;
    }

    public FailoverConfig getFailover() {
        return failover;
    }

    public void setFailover(FailoverConfig failover) {
        this.failover = failover;
    }

    /**
     * Configuration for a single region.
     */
    public static class RegionConfig {
        private String name;
        private List<String> endpoints;
        private double weight;

        public RegionConfig() {
            this.weight = 1.0;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public List<String> getEndpoints() {
            return endpoints;
        }

        public void setEndpoints(List<String> endpoints) {
            this.endpoints = endpoints;
        }

        public double getWeight() {
            return weight;
        }

        public void setWeight(double weight) {
            this.weight = weight;
        }
    }

    /**
     * Consensus configuration.
     */
    public static class ConsensusConfig {
        private String protocol;
        private int quorumSize;
        private long leaderLeaseDurationMs;

        public ConsensusConfig() {
            this.protocol = "multi-paxos";
            this.quorumSize = 2;
            this.leaderLeaseDurationMs = 10000;
        }

        public String getProtocol() {
            return protocol;
        }

        public void setProtocol(String protocol) {
            this.protocol = protocol;
        }

        public int getQuorumSize() {
            return quorumSize;
        }

        public void setQuorumSize(int quorumSize) {
            this.quorumSize = quorumSize;
        }

        public long getLeaderLeaseDurationMs() {
            return leaderLeaseDurationMs;
        }

        public void setLeaderLeaseDurationMs(long leaderLeaseDurationMs) {
            this.leaderLeaseDurationMs = leaderLeaseDurationMs;
        }
    }

    /**
     * Timing configuration.
     */
    public static class TimingConfig {
        private long prepareTimeoutMs;
        private long commitTimeoutMs;
        private long maxClockSkewMs;

        public TimingConfig() {
            this.prepareTimeoutMs = 5000;
            this.commitTimeoutMs = 10000;
            this.maxClockSkewMs = 500;
        }

        public long getPrepareTimeoutMs() {
            return prepareTimeoutMs;
        }

        public void setPrepareTimeoutMs(long prepareTimeoutMs) {
            this.prepareTimeoutMs = prepareTimeoutMs;
        }

        public long getCommitTimeoutMs() {
            return commitTimeoutMs;
        }

        public void setCommitTimeoutMs(long commitTimeoutMs) {
            this.commitTimeoutMs = commitTimeoutMs;
        }

        public long getMaxClockSkewMs() {
            return maxClockSkewMs;
        }

        public void setMaxClockSkewMs(long maxClockSkewMs) {
            this.maxClockSkewMs = maxClockSkewMs;
        }
    }

    /**
     * Conflict resolution configuration.
     */
    public static class ConflictResolutionConfig {
        private String strategy;

        public ConflictResolutionConfig() {
            this.strategy = "timestamp";
        }

        public String getStrategy() {
            return strategy;
        }

        public void setStrategy(String strategy) {
            this.strategy = strategy;
        }
    }

    /**
     * Replication configuration.
     */
    public static class ReplicationConfig {
        private String mode;
        private int quorumWrites;

        public ReplicationConfig() {
            this.mode = "semi-synchronous";
            this.quorumWrites = 2;
        }

        public String getMode() {
            return mode;
        }

        public void setMode(String mode) {
            this.mode = mode;
        }

        public int getQuorumWrites() {
            return quorumWrites;
        }

        public void setQuorumWrites(int quorumWrites) {
            this.quorumWrites = quorumWrites;
        }
    }

    /**
     * Failover configuration.
     */
    public static class FailoverConfig {
        private long detectionTimeoutMs;
        private String recoveryMode;

        public FailoverConfig() {
            this.detectionTimeoutMs = 30000;
            this.recoveryMode = "automatic";
        }

        public long getDetectionTimeoutMs() {
            return detectionTimeoutMs;
        }

        public void setDetectionTimeoutMs(long detectionTimeoutMs) {
            this.detectionTimeoutMs = detectionTimeoutMs;
        }

        public String getRecoveryMode() {
            return recoveryMode;
        }

        public void setRecoveryMode(String recoveryMode) {
            this.recoveryMode = recoveryMode;
        }
    }
}
