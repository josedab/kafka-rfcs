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

import org.apache.kafka.wasm.security.Capability;
import org.apache.kafka.wasm.security.SecurityPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Represents an instance of a WASM plugin with its execution context
 */
public class WasmPluginInstance implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(WasmPluginInstance.class);

    private final String pluginId;
    private final WasmModule module;
    private final SecurityPolicy securityPolicy;
    private final ResourceLimiter resourceLimiter;
    private final Map<String, HostFunction> hostFunctions = new HashMap<>();
    private final AtomicInteger activeRequests = new AtomicInteger(0);
    private final ByteBuffer memory;
    private volatile boolean closed = false;

    // Simulated WASM memory (in real implementation, this would be managed by Wasmtime/Wasmer)
    private static final int DEFAULT_MEMORY_SIZE = 1024 * 1024; // 1MB initial

    @FunctionalInterface
    public interface HostFunction {
        int call(WasmPluginInstance instance, Object... args);
    }

    @FunctionalInterface
    public interface HostFunctionLinker {
        void link(String pluginId, WasmPluginInstance instance);
    }

    public WasmPluginInstance(
            String pluginId,
            WasmModule module,
            SecurityPolicy securityPolicy,
            ResourceLimiter resourceLimiter,
            HostFunctionLinker linker) {
        this.pluginId = pluginId;
        this.module = module;
        this.securityPolicy = securityPolicy;
        this.resourceLimiter = resourceLimiter;
        this.memory = ByteBuffer.allocateDirect(DEFAULT_MEMORY_SIZE);

        // Link host functions
        if (linker != null) {
            linker.link(pluginId, this);
        }

        log.debug("Created WASM plugin instance: {}", pluginId);
    }

    /**
     * Configure the plugin with properties
     *
     * @param config Configuration properties
     * @return 0 on success, non-zero on error
     */
    public int configure(Map<String, String> config) throws WasmException {
        checkNotClosed();
        log.info("Configuring plugin: {} with {} properties", pluginId, config.size());

        // In real implementation, this would call the plugin's configure() function
        // For now, we simulate it
        return 0; // Success
    }

    /**
     * Transform a record using the plugin
     *
     * @param input Input data
     * @return Transformed data
     * @throws WasmException if transformation fails
     */
    public byte[] transform(byte[] input) throws WasmException {
        checkNotClosed();
        activeRequests.incrementAndGet();
        try {
            long startTime = System.currentTimeMillis();

            // In real implementation, this would call the plugin's transform() function
            // For now, we simulate it
            log.debug("Plugin {} transforming {} bytes", pluginId, input.length);

            // Record CPU time
            long cpuTime = System.currentTimeMillis() - startTime;
            resourceLimiter.recordCpuTime(cpuTime);

            // For simulation, just return the input
            return input;
        } finally {
            activeRequests.decrementAndGet();
        }
    }

    /**
     * Register a host function that the plugin can call
     *
     * @param namespace Function namespace
     * @param name Function name
     * @param function Function implementation
     */
    public void registerHostFunction(String namespace, String name, HostFunction function) {
        String key = namespace + "::" + name;
        hostFunctions.put(key, function);
        log.debug("Registered host function: {}", key);
    }

    /**
     * Call a host function
     *
     * @param namespace Function namespace
     * @param name Function name
     * @param args Function arguments
     * @return Function result
     */
    public int callHostFunction(String namespace, String name, Object... args) {
        String key = namespace + "::" + name;
        HostFunction function = hostFunctions.get(key);
        if (function == null) {
            log.error("Host function not found: {}", key);
            return -1;
        }
        return function.call(this, args);
    }

    /**
     * Check if plugin has a specific capability
     *
     * @param capability Capability to check
     * @return true if plugin has the capability
     */
    public boolean hasCapability(Capability capability) {
        return securityPolicy.hasCapability(capability);
    }

    /**
     * Allocate memory in WASM instance
     *
     * @param size Number of bytes to allocate
     * @return Pointer to allocated memory
     */
    public long allocateMemory(int size) {
        if (!resourceLimiter.recordMemoryAllocation(size)) {
            log.error("Memory allocation failed: {} bytes requested, {} available",
                size, resourceLimiter.getAvailableMemory());
            return 0;
        }
        // In real implementation, this would use WASM linear memory
        return memory.position();
    }

    /**
     * Free allocated memory
     *
     * @param ptr Pointer to memory to free
     */
    public void freeMemory(long ptr) {
        // In real implementation, this would free WASM linear memory
        // For now, we just record the deallocation
        resourceLimiter.recordMemoryDeallocation(0); // Size would be tracked in real impl
    }

    /**
     * Read bytes from WASM memory
     *
     * @param ptr Pointer to memory
     * @param length Number of bytes to read
     * @return Byte array
     */
    public byte[] readMemory(long ptr, int length) {
        byte[] result = new byte[length];
        synchronized (memory) {
            int savedPosition = memory.position();
            memory.position((int) ptr);
            memory.get(result, 0, Math.min(length, memory.remaining()));
            memory.position(savedPosition);
        }
        return result;
    }

    /**
     * Write bytes to WASM memory
     *
     * @param ptr Pointer to memory
     * @param data Data to write
     */
    public void writeMemory(long ptr, byte[] data) {
        synchronized (memory) {
            int savedPosition = memory.position();
            memory.position((int) ptr);
            memory.put(data);
            memory.position(savedPosition);
        }
    }

    /**
     * Reset the plugin instance state
     */
    public void reset() {
        resourceLimiter.reset();
        memory.clear();
        log.debug("Reset plugin instance: {}", pluginId);
    }

    /**
     * Get the number of active requests being processed
     *
     * @return Active request count
     */
    public int getActiveRequests() {
        return activeRequests.get();
    }

    public String getPluginId() {
        return pluginId;
    }

    public WasmModule getModule() {
        return module;
    }

    public SecurityPolicy getSecurityPolicy() {
        return securityPolicy;
    }

    public ResourceLimiter getResourceLimiter() {
        return resourceLimiter;
    }

    private void checkNotClosed() throws WasmException {
        if (closed) {
            throw new WasmException("Plugin instance is closed: " + pluginId);
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }

        log.info("Closing plugin instance: {}", pluginId);
        closed = true;

        // Wait for active requests to complete
        int maxWaitSeconds = 30;
        int waited = 0;
        while (activeRequests.get() > 0 && waited < maxWaitSeconds) {
            try {
                Thread.sleep(100);
                waited++;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }

        if (activeRequests.get() > 0) {
            log.warn("Closing plugin {} with {} active requests", pluginId, activeRequests.get());
        }

        hostFunctions.clear();
        log.info("Closed plugin instance: {}", pluginId);
    }
}
