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

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Optimizes WASM module compilation and caching
 */
public class WasmOptimizer {
    private static final Logger log = LoggerFactory.getLogger(WasmOptimizer.class);

    private final Map<String, CompiledModule> compiledCache = new ConcurrentHashMap<>();
    private final Map<String, InstancePool> instancePools = new ConcurrentHashMap<>();
    private final OptimizationConfig config;

    public enum OptLevel {
        NONE(0),
        SPEED(2),
        SPEED_AND_SIZE(3);

        private final int level;

        OptLevel(int level) {
            this.level = level;
        }

        public int getLevel() {
            return level;
        }
    }

    public static class OptimizationConfig {
        private OptLevel optimizationLevel = OptLevel.SPEED_AND_SIZE;
        private boolean bulkMemory = true;
        private boolean simd = true;
        private boolean threads = false; // Single-threaded for safety
        private boolean enableAot = true;
        private boolean enableCaching = true;
        private int maxCacheSize = 100;

        public OptimizationConfig withOptimizationLevel(OptLevel level) {
            this.optimizationLevel = level;
            return this;
        }

        public OptimizationConfig withBulkMemory(boolean enable) {
            this.bulkMemory = enable;
            return this;
        }

        public OptimizationConfig withSimd(boolean enable) {
            this.simd = enable;
            return this;
        }

        public OptimizationConfig withThreads(boolean enable) {
            this.threads = enable;
            return this;
        }

        public OptimizationConfig withAot(boolean enable) {
            this.enableAot = enable;
            return this;
        }

        public OptimizationConfig withCaching(boolean enable) {
            this.enableCaching = enable;
            return this;
        }

        public OptimizationConfig withMaxCacheSize(int size) {
            this.maxCacheSize = size;
            return this;
        }

        public OptLevel getOptimizationLevel() {
            return optimizationLevel;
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

        public boolean isEnableAot() {
            return enableAot;
        }

        public boolean isEnableCaching() {
            return enableCaching;
        }

        public int getMaxCacheSize() {
            return maxCacheSize;
        }
    }

    public WasmOptimizer() {
        this(new OptimizationConfig());
    }

    public WasmOptimizer(OptimizationConfig config) {
        this.config = config;
        log.info("Initialized WASM Optimizer with level: {}, AOT: {}, caching: {}",
            config.getOptimizationLevel(),
            config.isEnableAot(),
            config.isEnableCaching());
    }

    /**
     * Compile and optimize a WASM module
     *
     * @param wasmBytes WASM module bytes
     * @return Compiled module
     * @throws WasmException if compilation fails
     */
    public CompiledModule compileAndOptimize(byte[] wasmBytes) throws WasmException {
        // Check cache
        String hash = computeHash(wasmBytes);
        if (config.isEnableCaching()) {
            CompiledModule cached = compiledCache.get(hash);
            if (cached != null) {
                log.debug("Using cached compiled module: {}", hash);
                return cached;
            }
        }

        log.info("Compiling WASM module ({} bytes) with optimization level: {}",
            wasmBytes.length, config.getOptimizationLevel());

        // In real implementation, this would use Wasmtime/Wasmer APIs to:
        // 1. Parse the WASM module
        // 2. Apply optimizations based on config
        // 3. Compile to native code
        // 4. Optionally perform AOT compilation

        // For now, we create a simulated compiled module
        WasmModule module = new WasmModule(wasmBytes);
        CompiledModule compiled = new CompiledModule(module, config);

        // Cache if enabled
        if (config.isEnableCaching()) {
            if (compiledCache.size() >= config.getMaxCacheSize()) {
                // Simple eviction: remove oldest entry
                String oldestKey = compiledCache.keySet().iterator().next();
                compiledCache.remove(oldestKey);
                log.debug("Evicted oldest cached module: {}", oldestKey);
            }
            compiledCache.put(hash, compiled);
            log.debug("Cached compiled module: {}", hash);
        }

        return compiled;
    }

    /**
     * Get or create an instance pool for a plugin
     *
     * @param pluginId Plugin identifier
     * @param module Compiled module
     * @param poolSize Pool size
     * @return Instance pool
     */
    public InstancePool getOrCreatePool(String pluginId, CompiledModule module, int poolSize) {
        return instancePools.computeIfAbsent(pluginId, id -> {
            log.info("Creating instance pool for plugin: {} (size: {})", id, poolSize);
            return new InstancePool(pluginId, module, poolSize);
        });
    }

    /**
     * Remove instance pool for a plugin
     *
     * @param pluginId Plugin identifier
     */
    public void removePool(String pluginId) {
        InstancePool pool = instancePools.remove(pluginId);
        if (pool != null) {
            pool.close();
            log.info("Removed instance pool for plugin: {}", pluginId);
        }
    }

    /**
     * Clear compilation cache
     */
    public void clearCache() {
        compiledCache.clear();
        log.info("Cleared compilation cache");
    }

    /**
     * Get cache statistics
     *
     * @return Map of statistics
     */
    public Map<String, Object> getCacheStats() {
        Map<String, Object> stats = new ConcurrentHashMap<>();
        stats.put("cached_modules", compiledCache.size());
        stats.put("max_cache_size", config.getMaxCacheSize());
        stats.put("instance_pools", instancePools.size());
        return stats;
    }

    private String computeHash(byte[] data) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(data);
            StringBuilder hexString = new StringBuilder();
            for (byte b : hash) {
                String hex = Integer.toHexString(0xff & b);
                if (hex.length() == 1) hexString.append('0');
                hexString.append(hex);
            }
            return hexString.toString();
        } catch (NoSuchAlgorithmException e) {
            log.error("SHA-256 algorithm not available", e);
            return String.valueOf(data.length); // Fallback
        }
    }

    /**
     * Represents a compiled WASM module ready for instantiation
     */
    public static class CompiledModule {
        private final WasmModule module;
        private final OptimizationConfig config;
        private final long compilationTimestamp;
        private final byte[] aotBytes; // AOT compiled bytes (if available)

        public CompiledModule(WasmModule module, OptimizationConfig config) {
            this.module = module;
            this.config = config;
            this.compilationTimestamp = System.currentTimeMillis();

            // In real implementation with AOT support:
            // if (config.isEnableAot() && engine.supportsAot()) {
            //     this.aotBytes = module.compileAot();
            // } else {
            //     this.aotBytes = null;
            // }
            this.aotBytes = null;
        }

        public WasmModule getModule() {
            return module;
        }

        public OptimizationConfig getConfig() {
            return config;
        }

        public long getCompilationTimestamp() {
            return compilationTimestamp;
        }

        public boolean hasAot() {
            return aotBytes != null;
        }

        public byte[] getAotBytes() {
            return aotBytes;
        }
    }
}
