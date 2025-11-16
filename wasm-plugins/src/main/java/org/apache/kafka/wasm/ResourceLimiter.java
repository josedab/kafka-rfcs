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
package org.apache.kafka.wasm;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Enforces resource limits on WASM plugin execution
 */
public class ResourceLimiter {
    private final long maxMemoryBytes;
    private final long maxCpuMillis;
    private final AtomicLong totalMemoryAllocated = new AtomicLong(0);
    private final AtomicLong totalCpuTimeMillis = new AtomicLong(0);

    public ResourceLimiter(long maxMemoryBytes, long maxCpuMillis) {
        this.maxMemoryBytes = maxMemoryBytes;
        this.maxCpuMillis = maxCpuMillis;
    }

    /**
     * Check if memory allocation is allowed
     *
     * @param bytes Number of bytes to allocate
     * @return true if allocation is allowed
     */
    public boolean allowMemoryAllocation(long bytes) {
        long current = totalMemoryAllocated.get();
        return current + bytes <= maxMemoryBytes;
    }

    /**
     * Record memory allocation
     *
     * @param bytes Number of bytes allocated
     * @return true if allocation succeeded
     */
    public boolean recordMemoryAllocation(long bytes) {
        long newTotal = totalMemoryAllocated.addAndGet(bytes);
        if (newTotal > maxMemoryBytes) {
            totalMemoryAllocated.addAndGet(-bytes); // Rollback
            return false;
        }
        return true;
    }

    /**
     * Record memory deallocation
     *
     * @param bytes Number of bytes deallocated
     */
    public void recordMemoryDeallocation(long bytes) {
        totalMemoryAllocated.addAndGet(-bytes);
    }

    /**
     * Check if CPU time limit is exceeded
     *
     * @param millis CPU time to check
     * @return true if within limit
     */
    public boolean allowCpuTime(long millis) {
        return totalCpuTimeMillis.get() + millis <= maxCpuMillis;
    }

    /**
     * Record CPU time used
     *
     * @param millis CPU time in milliseconds
     */
    public void recordCpuTime(long millis) {
        totalCpuTimeMillis.addAndGet(millis);
    }

    /**
     * Reset resource counters
     */
    public void reset() {
        totalMemoryAllocated.set(0);
        totalCpuTimeMillis.set(0);
    }

    public long getMaxMemoryBytes() {
        return maxMemoryBytes;
    }

    public long getMaxCpuMillis() {
        return maxCpuMillis;
    }

    public long getTotalMemoryAllocated() {
        return totalMemoryAllocated.get();
    }

    public long getTotalCpuTimeMillis() {
        return totalCpuTimeMillis.get();
    }

    public long getAvailableMemory() {
        return maxMemoryBytes - totalMemoryAllocated.get();
    }

    public long getAvailableCpuTime() {
        return maxCpuMillis - totalCpuTimeMillis.get();
    }
}
