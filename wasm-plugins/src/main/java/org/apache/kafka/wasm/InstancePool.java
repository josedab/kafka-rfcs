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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Pool of WASM plugin instances for efficient reuse
 * Reduces the overhead of creating new instances for frequently used plugins
 */
public class InstancePool implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(InstancePool.class);

    private final String pluginId;
    private final WasmOptimizer.CompiledModule compiledModule;
    private final int maxSize;
    private final Queue<WasmPluginInstance> available = new ConcurrentLinkedQueue<>();
    private final AtomicInteger totalInstances = new AtomicInteger(0);
    private final AtomicInteger activeInstances = new AtomicInteger(0);
    private volatile boolean closed = false;

    /**
     * Create an instance pool
     *
     * @param pluginId Plugin identifier
     * @param compiledModule Compiled WASM module
     * @param maxSize Maximum pool size
     */
    public InstancePool(String pluginId, WasmOptimizer.CompiledModule compiledModule, int maxSize) {
        this.pluginId = pluginId;
        this.compiledModule = compiledModule;
        this.maxSize = maxSize;
        log.debug("Created instance pool for plugin: {} (max size: {})", pluginId, maxSize);
    }

    /**
     * Acquire an instance from the pool
     * If no instances are available and pool is not full, creates a new one
     *
     * @return WASM plugin instance
     * @throws WasmException if instance creation fails
     */
    public WasmPluginInstance acquire() throws WasmException {
        if (closed) {
            throw new WasmException("Instance pool is closed: " + pluginId);
        }

        WasmPluginInstance instance = available.poll();
        if (instance != null) {
            activeInstances.incrementAndGet();
            log.trace("Acquired pooled instance for plugin: {}", pluginId);
            return instance;
        }

        // No available instances, create new if under limit
        if (totalInstances.get() < maxSize) {
            instance = createNewInstance();
            totalInstances.incrementAndGet();
            activeInstances.incrementAndGet();
            log.debug("Created new pooled instance for plugin: {} (total: {})",
                pluginId, totalInstances.get());
            return instance;
        }

        // Pool is full and no instances available
        // In real implementation, we might wait or create temporary instance
        log.warn("Instance pool exhausted for plugin: {}, creating temporary instance", pluginId);
        return createNewInstance();
    }

    /**
     * Release an instance back to the pool
     *
     * @param instance Instance to release
     */
    public void release(WasmPluginInstance instance) {
        if (instance == null) {
            return;
        }

        activeInstances.decrementAndGet();

        if (closed) {
            // Pool is closed, just close the instance
            try {
                instance.close();
            } catch (Exception e) {
                log.error("Error closing instance", e);
            }
            return;
        }

        try {
            // Reset instance state before returning to pool
            instance.reset();

            // Return to pool if under size limit
            if (available.size() < maxSize) {
                available.offer(instance);
                log.trace("Released instance back to pool: {}", pluginId);
            } else {
                // Pool is full, close the instance
                instance.close();
                totalInstances.decrementAndGet();
                log.debug("Pool full, closed excess instance: {}", pluginId);
            }
        } catch (Exception e) {
            log.error("Error releasing instance to pool", e);
            try {
                instance.close();
                totalInstances.decrementAndGet();
            } catch (Exception ex) {
                log.error("Error closing instance after release failure", ex);
            }
        }
    }

    /**
     * Warm up the pool by pre-creating instances
     *
     * @param count Number of instances to create
     * @throws WasmException if instance creation fails
     */
    public void warmUp(int count) throws WasmException {
        int toCreate = Math.min(count, maxSize - totalInstances.get());
        log.info("Warming up instance pool for plugin: {} ({} instances)", pluginId, toCreate);

        for (int i = 0; i < toCreate; i++) {
            try {
                WasmPluginInstance instance = createNewInstance();
                available.offer(instance);
                totalInstances.incrementAndGet();
            } catch (WasmException e) {
                log.error("Failed to warm up instance pool", e);
                throw e;
            }
        }
    }

    /**
     * Clear all instances from the pool
     */
    public void clear() {
        log.info("Clearing instance pool for plugin: {}", pluginId);

        WasmPluginInstance instance;
        while ((instance = available.poll()) != null) {
            try {
                instance.close();
                totalInstances.decrementAndGet();
            } catch (Exception e) {
                log.error("Error closing instance during pool clear", e);
            }
        }
    }

    /**
     * Get pool statistics
     *
     * @return Pool stats
     */
    public PoolStats getStats() {
        return new PoolStats(
            totalInstances.get(),
            activeInstances.get(),
            available.size(),
            maxSize
        );
    }

    private WasmPluginInstance createNewInstance() throws WasmException {
        // In real implementation, this would instantiate from the compiled module
        // For now, we create a basic instance
        log.trace("Creating new instance for plugin: {}", pluginId);

        // This is a simplified version
        // Real implementation would use the compiled module to create instances
        return new WasmPluginInstance(
            pluginId,
            compiledModule.getModule(),
            null,
            new ResourceLimiter(50 * 1024 * 1024, 100),
            null
        );
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }

        log.info("Closing instance pool for plugin: {}", pluginId);
        closed = true;
        clear();
    }

    /**
     * Pool statistics
     */
    public static class PoolStats {
        private final int totalInstances;
        private final int activeInstances;
        private final int availableInstances;
        private final int maxSize;

        public PoolStats(int totalInstances, int activeInstances, int availableInstances, int maxSize) {
            this.totalInstances = totalInstances;
            this.activeInstances = activeInstances;
            this.availableInstances = availableInstances;
            this.maxSize = maxSize;
        }

        public int getTotalInstances() {
            return totalInstances;
        }

        public int getActiveInstances() {
            return activeInstances;
        }

        public int getAvailableInstances() {
            return availableInstances;
        }

        public int getMaxSize() {
            return maxSize;
        }

        public double getUtilization() {
            return maxSize > 0 ? (double) totalInstances / maxSize : 0.0;
        }

        @Override
        public String toString() {
            return String.format(
                "PoolStats{total=%d, active=%d, available=%d, max=%d, utilization=%.1f%%}",
                totalInstances, activeInstances, availableInstances, maxSize, getUtilization() * 100
            );
        }
    }
}
