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
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages WASM runtime instances and provides plugin loading/execution capabilities.
 * This is the core component that integrates WebAssembly runtime with Kafka's plugin system.
 */
public class WasmRuntimeManager implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(WasmRuntimeManager.class);

    private final Map<String, WasmModule> modules = new ConcurrentHashMap<>();
    private final Map<String, WasmPluginInstance> instances = new ConcurrentHashMap<>();
    private final ResourceLimiter resourceLimiter;
    private final SecurityPolicy defaultSecurityPolicy;
    private volatile boolean closed = false;

    /**
     * Configuration for the WASM runtime
     */
    public static class Config {
        private int optimizationLevel = 2;
        private boolean debugInfo = false;
        private boolean bulkMemory = true;
        private boolean simd = true;
        private boolean threads = false; // Single-threaded for safety
        private long defaultMemoryLimitBytes = 50 * 1024 * 1024; // 50MB default
        private long defaultCpuLimitMillis = 100; // 100ms default

        public Config withOptimizationLevel(int level) {
            this.optimizationLevel = level;
            return this;
        }

        public Config withDebugInfo(boolean enable) {
            this.debugInfo = enable;
            return this;
        }

        public Config withBulkMemory(boolean enable) {
            this.bulkMemory = enable;
            return this;
        }

        public Config withSimd(boolean enable) {
            this.simd = enable;
            return this;
        }

        public Config withThreads(boolean enable) {
            this.threads = enable;
            return this;
        }

        public Config withDefaultMemoryLimit(long bytes) {
            this.defaultMemoryLimitBytes = bytes;
            return this;
        }

        public Config withDefaultCpuLimit(long millis) {
            this.defaultCpuLimitMillis = millis;
            return this;
        }

        public int getOptimizationLevel() {
            return optimizationLevel;
        }

        public boolean isDebugInfo() {
            return debugInfo;
        }

        public boolean isBulkMemory() {
            return bulkMemory;
        }

        public boolean isSimd() {
            return simd;
        }

        public boolean isThreads() {
            return threads;
        }

        public long getDefaultMemoryLimitBytes() {
            return defaultMemoryLimitBytes;
        }

        public long getDefaultCpuLimitMillis() {
            return defaultCpuLimitMillis;
        }
    }

    public WasmRuntimeManager() {
        this(new Config());
    }

    public WasmRuntimeManager(Config config) {
        this.resourceLimiter = new ResourceLimiter(
            config.getDefaultMemoryLimitBytes(),
            config.getDefaultCpuLimitMillis()
        );
        this.defaultSecurityPolicy = SecurityPolicy.defaultPolicy();
        log.info("Initialized WASM Runtime Manager with config: optimization={}, memory={}MB, cpu={}ms",
            config.getOptimizationLevel(),
            config.getDefaultMemoryLimitBytes() / (1024 * 1024),
            config.getDefaultCpuLimitMillis());
    }

    /**
     * Load a plugin from WASM bytes
     *
     * @param pluginId Unique identifier for the plugin
     * @param wasmBytes Compiled WASM module bytes
     * @return WasmPluginInstance ready for execution
     * @throws WasmException if loading fails
     */
    public WasmPluginInstance loadPlugin(String pluginId, byte[] wasmBytes) throws WasmException {
        return loadPlugin(pluginId, wasmBytes, defaultSecurityPolicy);
    }

    /**
     * Load a plugin from WASM bytes with custom security policy
     *
     * @param pluginId Unique identifier for the plugin
     * @param wasmBytes Compiled WASM module bytes
     * @param securityPolicy Security policy to apply
     * @return WasmPluginInstance ready for execution
     * @throws WasmException if loading fails
     */
    public WasmPluginInstance loadPlugin(String pluginId, byte[] wasmBytes, SecurityPolicy securityPolicy)
            throws WasmException {
        if (closed) {
            throw new WasmException("Runtime manager is closed");
        }

        if (instances.containsKey(pluginId)) {
            throw new WasmException("Plugin already loaded: " + pluginId);
        }

        try {
            log.info("Loading plugin: {} (size: {} bytes)", pluginId, wasmBytes.length);

            // Compile WASM module
            WasmModule module = compileModule(wasmBytes);
            modules.put(pluginId, module);

            // Create instance with security policy
            WasmPluginInstance instance = createInstance(pluginId, module, securityPolicy);
            instances.put(pluginId, instance);

            log.info("Successfully loaded plugin: {}", pluginId);
            return instance;
        } catch (Exception e) {
            log.error("Failed to load plugin: {}", pluginId, e);
            throw new WasmException("Failed to load plugin: " + pluginId, e);
        }
    }

    /**
     * Unload a plugin and free associated resources
     *
     * @param pluginId Plugin to unload
     */
    public void unloadPlugin(String pluginId) {
        WasmPluginInstance instance = instances.remove(pluginId);
        if (instance != null) {
            try {
                instance.close();
                log.info("Unloaded plugin: {}", pluginId);
            } catch (Exception e) {
                log.error("Error unloading plugin: {}", pluginId, e);
            }
        }

        modules.remove(pluginId);
    }

    /**
     * Get a loaded plugin instance
     *
     * @param pluginId Plugin identifier
     * @return Plugin instance or null if not found
     */
    public WasmPluginInstance getPluginInstance(String pluginId) {
        return instances.get(pluginId);
    }

    /**
     * Check if a plugin is loaded
     *
     * @param pluginId Plugin identifier
     * @return true if loaded
     */
    public boolean isPluginLoaded(String pluginId) {
        return instances.containsKey(pluginId);
    }

    /**
     * Get count of loaded plugins
     *
     * @return Number of loaded plugins
     */
    public int getLoadedPluginCount() {
        return instances.size();
    }

    private WasmModule compileModule(byte[] wasmBytes) throws WasmException {
        // This is a placeholder for actual WASM compilation
        // In real implementation, this would use Wasmtime/Wasmer Java bindings
        log.debug("Compiling WASM module ({} bytes)", wasmBytes.length);
        return new WasmModule(wasmBytes);
    }

    private WasmPluginInstance createInstance(String pluginId, WasmModule module, SecurityPolicy securityPolicy)
            throws WasmException {
        // This is a placeholder for actual instance creation
        // In real implementation, this would:
        // 1. Create a Store with resource limits
        // 2. Create WASI context
        // 3. Link host functions
        // 4. Instantiate the module
        log.debug("Creating instance for plugin: {}", pluginId);

        WasmPluginInstance instance = new WasmPluginInstance(
            pluginId,
            module,
            securityPolicy,
            resourceLimiter,
            this::linkHostFunctions
        );

        return instance;
    }

    /**
     * Link host functions that plugins can call
     */
    private void linkHostFunctions(String pluginId, WasmPluginInstance instance) {
        // Link Kafka API functions
        instance.registerHostFunction("kafka", "send_record", this::hostSendRecord);
        instance.registerHostFunction("kafka", "log", this::hostLog);
        instance.registerHostFunction("kafka", "alloc", this::hostAlloc);
        instance.registerHostFunction("kafka", "free", this::hostFree);
        instance.registerHostFunction("kafka", "get_timestamp", this::hostGetTimestamp);
    }

    // Host function implementations
    private int hostSendRecord(WasmPluginInstance instance, Object... args) {
        try {
            String topic = readString(instance, (long) args[0], (int) args[1]);
            byte[] key = readBytes(instance, (long) args[2], (int) args[3]);
            byte[] value = readBytes(instance, (long) args[4], (int) args[5]);

            // Check capabilities
            if (!instance.hasCapability(Capability.PRODUCE)) {
                log.error("Plugin {} lacks PRODUCE capability", instance.getPluginId());
                throw new SecurityException("Plugin lacks PRODUCE capability");
            }

            log.debug("Plugin {} sending record to topic: {}", instance.getPluginId(), topic);
            // Actual Kafka send would happen here
            return 0; // Success
        } catch (Exception e) {
            log.error("Error in send_record", e);
            return -1;
        }
    }

    private int hostLog(WasmPluginInstance instance, Object... args) {
        try {
            int level = (int) args[0];
            String message = readString(instance, (long) args[1], (int) args[2]);

            switch (level) {
                case 0: // ERROR
                    log.error("[Plugin {}] {}", instance.getPluginId(), message);
                    break;
                case 1: // WARN
                    log.warn("[Plugin {}] {}", instance.getPluginId(), message);
                    break;
                case 2: // INFO
                    log.info("[Plugin {}] {}", instance.getPluginId(), message);
                    break;
                case 3: // DEBUG
                    log.debug("[Plugin {}] {}", instance.getPluginId(), message);
                    break;
                default:
                    log.trace("[Plugin {}] {}", instance.getPluginId(), message);
            }
            return 0;
        } catch (Exception e) {
            log.error("Error in log", e);
            return -1;
        }
    }

    private long hostAlloc(WasmPluginInstance instance, Object... args) {
        try {
            int size = (int) args[0];
            return instance.allocateMemory(size);
        } catch (Exception e) {
            log.error("Error in alloc", e);
            return 0;
        }
    }

    private int hostFree(WasmPluginInstance instance, Object... args) {
        try {
            long ptr = (long) args[0];
            instance.freeMemory(ptr);
            return 0;
        } catch (Exception e) {
            log.error("Error in free", e);
            return -1;
        }
    }

    private long hostGetTimestamp(WasmPluginInstance instance, Object... args) {
        return System.currentTimeMillis();
    }

    // Helper methods
    private String readString(WasmPluginInstance instance, long ptr, int len) {
        byte[] bytes = readBytes(instance, ptr, len);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private byte[] readBytes(WasmPluginInstance instance, long ptr, int len) {
        // Read from WASM memory
        return instance.readMemory(ptr, len);
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }

        log.info("Shutting down WASM Runtime Manager");
        closed = true;

        // Close all instances
        for (Map.Entry<String, WasmPluginInstance> entry : instances.entrySet()) {
            try {
                entry.getValue().close();
            } catch (Exception e) {
                log.error("Error closing plugin: {}", entry.getKey(), e);
            }
        }

        instances.clear();
        modules.clear();

        log.info("WASM Runtime Manager shutdown complete");
    }
}
