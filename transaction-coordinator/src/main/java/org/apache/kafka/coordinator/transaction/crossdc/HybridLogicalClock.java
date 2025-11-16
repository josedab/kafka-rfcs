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

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Hybrid Logical Clock implementation for cross-datacenter transactions.
 * Provides a monotonically increasing timestamp that combines physical and logical components.
 */
public class HybridLogicalClock {
    private final AtomicLong physicalTime;
    private final AtomicLong logicalTime;
    private final int nodeId;

    public HybridLogicalClock(int nodeId) {
        this.nodeId = nodeId;
        this.physicalTime = new AtomicLong(System.currentTimeMillis());
        this.logicalTime = new AtomicLong(0);
    }

    /**
     * Generate a new timestamp.
     * @return A hybrid timestamp combining physical and logical time
     */
    public HybridTimestamp now() {
        long physical = System.currentTimeMillis();
        long logical = 0;

        while (true) {
            long currentPhysical = physicalTime.get();
            long currentLogical = logicalTime.get();

            if (physical > currentPhysical) {
                // Physical time advanced, reset logical
                if (physicalTime.compareAndSet(currentPhysical, physical)) {
                    logicalTime.set(0);
                    return new HybridTimestamp(physical, 0, nodeId);
                }
            } else {
                // Same physical time, increment logical
                physical = currentPhysical;
                logical = currentLogical + 1;

                if (logicalTime.compareAndSet(currentLogical, logical)) {
                    return new HybridTimestamp(physical, logical, nodeId);
                }
            }
        }
    }

    /**
     * Update the clock with a remote timestamp to maintain causality.
     * @param remote The remote timestamp to synchronize with
     * @return A new timestamp that is greater than both local and remote
     */
    public HybridTimestamp update(HybridTimestamp remote) {
        while (true) {
            HybridTimestamp local = now();

            if (local.compareTo(remote) >= 0) {
                return local;
            }

            // Update to remote + 1
            long newPhysical = Math.max(local.physical, remote.physical);
            long newLogical = (newPhysical == remote.physical) ?
                remote.logical + 1 : 0;

            if (physicalTime.compareAndSet(local.physical, newPhysical) &&
                logicalTime.compareAndSet(local.logical, newLogical)) {
                return new HybridTimestamp(newPhysical, newLogical, nodeId);
            }
        }
    }

    /**
     * Hybrid timestamp combining physical and logical time components.
     */
    public static class HybridTimestamp implements Comparable<HybridTimestamp> {
        private final long physical;
        private final long logical;
        private final int nodeId;

        public HybridTimestamp(long physical, long logical, int nodeId) {
            this.physical = physical;
            this.logical = logical;
            this.nodeId = nodeId;
        }

        public long getPhysical() {
            return physical;
        }

        public long getLogical() {
            return logical;
        }

        public int getNodeId() {
            return nodeId;
        }

        @Override
        public int compareTo(HybridTimestamp other) {
            int physicalCmp = Long.compare(physical, other.physical);
            if (physicalCmp != 0) return physicalCmp;

            int logicalCmp = Long.compare(logical, other.logical);
            if (logicalCmp != 0) return logicalCmp;

            return Integer.compare(nodeId, other.nodeId);
        }

        /**
         * Serialize timestamp to bytes.
         * @return 20-byte representation (8 bytes physical + 8 bytes logical + 4 bytes nodeId)
         */
        public byte[] toBytes() {
            ByteBuffer buffer = ByteBuffer.allocate(20);
            buffer.putLong(physical);
            buffer.putLong(logical);
            buffer.putInt(nodeId);
            return buffer.array();
        }

        /**
         * Deserialize timestamp from bytes.
         * @param bytes The byte array to deserialize from
         * @return The deserialized HybridTimestamp
         */
        public static HybridTimestamp fromBytes(byte[] bytes) {
            if (bytes.length != 20) {
                throw new IllegalArgumentException("Invalid byte array length: " + bytes.length);
            }
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            long physical = buffer.getLong();
            long logical = buffer.getLong();
            int nodeId = buffer.getInt();
            return new HybridTimestamp(physical, logical, nodeId);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            HybridTimestamp that = (HybridTimestamp) o;
            return physical == that.physical &&
                   logical == that.logical &&
                   nodeId == that.nodeId;
        }

        @Override
        public int hashCode() {
            int result = Long.hashCode(physical);
            result = 31 * result + Long.hashCode(logical);
            result = 31 * result + nodeId;
            return result;
        }

        @Override
        public String toString() {
            return String.format("HybridTimestamp(physical=%d, logical=%d, nodeId=%d)",
                physical, logical, nodeId);
        }
    }
}
