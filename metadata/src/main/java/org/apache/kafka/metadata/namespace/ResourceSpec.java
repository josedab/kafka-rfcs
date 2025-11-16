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
package org.apache.kafka.metadata.namespace;

import java.util.Objects;

/**
 * Resource specifications for a namespace including limits, guaranteed resources,
 * and burstable configurations.
 */
public class ResourceSpec {
    private final ResourceLimits limits;
    private final ResourceGuaranteed guaranteed;
    private final BurstableConfig burstable;

    public ResourceSpec(
            ResourceLimits limits,
            ResourceGuaranteed guaranteed,
            BurstableConfig burstable) {
        this.limits = Objects.requireNonNull(limits, "limits cannot be null");
        this.guaranteed = Objects.requireNonNull(guaranteed, "guaranteed cannot be null");
        this.burstable = burstable != null ? burstable : new BurstableConfig(false, 1.0);
    }

    public ResourceLimits getLimits() {
        return limits;
    }

    public ResourceGuaranteed getGuaranteed() {
        return guaranteed;
    }

    public BurstableConfig getBurstable() {
        return burstable;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ResourceSpec that = (ResourceSpec) o;
        return Objects.equals(limits, that.limits) &&
               Objects.equals(guaranteed, that.guaranteed) &&
               Objects.equals(burstable, that.burstable);
    }

    @Override
    public int hashCode() {
        return Objects.hash(limits, guaranteed, burstable);
    }

    @Override
    public String toString() {
        return "ResourceSpec{" +
               "limits=" + limits +
               ", guaranteed=" + guaranteed +
               ", burstable=" + burstable +
               '}';
    }

    public static class ResourceLimits {
        private final String cpu;
        private final String memory;
        private final String storage;
        private final String bandwidth;
        private final int partitions;
        private final int connections;

        public ResourceLimits(String cpu, String memory, String storage,
                            String bandwidth, int partitions, int connections) {
            this.cpu = cpu;
            this.memory = memory;
            this.storage = storage;
            this.bandwidth = bandwidth;
            this.partitions = partitions;
            this.connections = connections;
        }

        public String getCpu() { return cpu; }
        public String getMemory() { return memory; }
        public String getStorage() { return storage; }
        public String getBandwidth() { return bandwidth; }
        public int getPartitions() { return partitions; }
        public int getConnections() { return connections; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ResourceLimits that = (ResourceLimits) o;
            return partitions == that.partitions &&
                   connections == that.connections &&
                   Objects.equals(cpu, that.cpu) &&
                   Objects.equals(memory, that.memory) &&
                   Objects.equals(storage, that.storage) &&
                   Objects.equals(bandwidth, that.bandwidth);
        }

        @Override
        public int hashCode() {
            return Objects.hash(cpu, memory, storage, bandwidth, partitions, connections);
        }

        @Override
        public String toString() {
            return "ResourceLimits{" +
                   "cpu='" + cpu + '\'' +
                   ", memory='" + memory + '\'' +
                   ", storage='" + storage + '\'' +
                   ", bandwidth='" + bandwidth + '\'' +
                   ", partitions=" + partitions +
                   ", connections=" + connections +
                   '}';
        }
    }

    public static class ResourceGuaranteed {
        private final String cpu;
        private final String memory;
        private final String storage;
        private final String bandwidth;

        public ResourceGuaranteed(String cpu, String memory, String storage, String bandwidth) {
            this.cpu = cpu;
            this.memory = memory;
            this.storage = storage;
            this.bandwidth = bandwidth;
        }

        public String getCpu() { return cpu; }
        public String getMemory() { return memory; }
        public String getStorage() { return storage; }
        public String getBandwidth() { return bandwidth; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ResourceGuaranteed that = (ResourceGuaranteed) o;
            return Objects.equals(cpu, that.cpu) &&
                   Objects.equals(memory, that.memory) &&
                   Objects.equals(storage, that.storage) &&
                   Objects.equals(bandwidth, that.bandwidth);
        }

        @Override
        public int hashCode() {
            return Objects.hash(cpu, memory, storage, bandwidth);
        }

        @Override
        public String toString() {
            return "ResourceGuaranteed{" +
                   "cpu='" + cpu + '\'' +
                   ", memory='" + memory + '\'' +
                   ", storage='" + storage + '\'' +
                   ", bandwidth='" + bandwidth + '\'' +
                   '}';
        }
    }

    public static class BurstableConfig {
        private final boolean enabled;
        private final double multiplier;

        public BurstableConfig(boolean enabled, double multiplier) {
            this.enabled = enabled;
            this.multiplier = multiplier;
        }

        public boolean isEnabled() { return enabled; }
        public double getMultiplier() { return multiplier; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            BurstableConfig that = (BurstableConfig) o;
            return enabled == that.enabled &&
                   Double.compare(that.multiplier, multiplier) == 0;
        }

        @Override
        public int hashCode() {
            return Objects.hash(enabled, multiplier);
        }

        @Override
        public String toString() {
            return "BurstableConfig{" +
                   "enabled=" + enabled +
                   ", multiplier=" + multiplier +
                   '}';
        }
    }
}
