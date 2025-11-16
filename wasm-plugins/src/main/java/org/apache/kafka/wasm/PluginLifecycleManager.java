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

import org.apache.kafka.wasm.security.SecurityPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Manages the lifecycle of WASM plugins including deployment, hot reload, and undeployment
 */
public class PluginLifecycleManager implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(PluginLifecycleManager.class);

    private final Map<String, PluginState> plugins = new ConcurrentHashMap<>();
    private final WasmRuntimeManager runtime;
    private final PluginRegistry registry;
    private final HotReloadManager hotReloader;
    private volatile boolean closed = false;

    public PluginLifecycleManager(WasmRuntimeManager runtime) {
        this(runtime, new PluginRegistry(), new HotReloadManager());
    }

    public PluginLifecycleManager(WasmRuntimeManager runtime, PluginRegistry registry, HotReloadManager hotReloader) {
        this.runtime = runtime;
        this.registry = registry;
        this.hotReloader = hotReloader;
        log.info("Initialized Plugin Lifecycle Manager");
    }

    /**
     * Deploy a plugin from its descriptor
     *
     * @param descriptor Plugin descriptor
     * @throws WasmException if deployment fails
     */
    public void deployPlugin(PluginDescriptor descriptor) throws WasmException {
        if (closed) {
            throw new WasmException("Lifecycle manager is closed");
        }

        String pluginId = descriptor.getId();
        log.info("Deploying plugin: {} (version: {})", descriptor.getName(), descriptor.getVersion());

        if (plugins.containsKey(pluginId)) {
            throw new WasmException("Plugin already deployed: " + pluginId);
        }

        try {
            // Download plugin binary
            byte[] wasmBytes = downloadPlugin(descriptor);

            // Validate WASM module
            ValidationResult validation = validateWasm(wasmBytes, descriptor);
            if (!validation.isValid()) {
                throw new WasmException("Plugin validation failed: " + validation.getErrors());
            }

            // Create security policy
            SecurityPolicy securityPolicy = SecurityPolicy.fromDescriptor(descriptor);

            // Load into runtime
            WasmPluginInstance instance = runtime.loadPlugin(pluginId, wasmBytes, securityPolicy);

            // Configure plugin
            Map<String, String> config = descriptor.getConfiguration();
            instance.configure(config);

            // Store state
            PluginState state = new PluginState(
                pluginId,
                instance,
                descriptor,
                PluginStatus.RUNNING
            );

            plugins.put(pluginId, state);

            // Setup hot reload if enabled
            if (descriptor.isHotReloadEnabled() && !descriptor.getSourcePath().isEmpty()) {
                hotReloader.watch(pluginId, descriptor.getSourcePath(), bytes -> {
                    try {
                        hotReload(pluginId, bytes);
                    } catch (WasmException e) {
                        log.error("Hot reload failed for plugin: {}", pluginId, e);
                    }
                });
            }

            log.info("Successfully deployed plugin: {}", pluginId);
        } catch (Exception e) {
            log.error("Failed to deploy plugin: {}", pluginId, e);
            throw new WasmException("Failed to deploy plugin: " + pluginId, e);
        }
    }

    /**
     * Hot reload a plugin with new WASM bytes
     *
     * @param pluginId Plugin to reload
     * @param newWasmBytes New WASM module bytes
     * @throws WasmException if reload fails
     */
    public void hotReload(String pluginId, byte[] newWasmBytes) throws WasmException {
        PluginState oldState = plugins.get(pluginId);
        if (oldState == null) {
            throw new WasmException("Plugin not found: " + pluginId);
        }

        log.info("Hot reloading plugin: {}", pluginId);

        try {
            // Validate new WASM module
            ValidationResult validation = validateWasm(newWasmBytes, oldState.getDescriptor());
            if (!validation.isValid()) {
                throw new WasmException("New plugin version validation failed: " + validation.getErrors());
            }

            // Load new version
            SecurityPolicy securityPolicy = SecurityPolicy.fromDescriptor(oldState.getDescriptor());
            WasmPluginInstance newInstance = runtime.loadPlugin(
                pluginId + "-new",
                newWasmBytes,
                securityPolicy
            );

            // Configure with same config
            newInstance.configure(oldState.getDescriptor().getConfiguration());

            // Mark old instance as draining
            oldState.setStatus(PluginStatus.DRAINING);

            // Wait for in-flight requests to complete (max 30 seconds)
            int maxWaitSeconds = 30;
            int waited = 0;
            while (oldState.getActiveRequests() > 0 && waited < maxWaitSeconds) {
                Thread.sleep(100);
                waited++;
            }

            if (oldState.getActiveRequests() > 0) {
                log.warn("Hot reload proceeding with {} active requests still pending", oldState.getActiveRequests());
            }

            // Atomic swap
            PluginState newState = new PluginState(
                pluginId,
                newInstance,
                oldState.getDescriptor(),
                PluginStatus.RUNNING
            );

            plugins.put(pluginId, newState);

            // Cleanup old instance
            oldState.getInstance().close();
            runtime.unloadPlugin(pluginId + "-old");

            log.info("Successfully hot reloaded plugin: {}", pluginId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new WasmException("Hot reload interrupted", e);
        } catch (Exception e) {
            log.error("Hot reload failed for plugin: {}", pluginId, e);
            throw new WasmException("Hot reload failed: " + pluginId, e);
        }
    }

    /**
     * Undeploy a plugin
     *
     * @param pluginId Plugin to undeploy
     */
    public void undeployPlugin(String pluginId) {
        PluginState state = plugins.remove(pluginId);
        if (state == null) {
            log.warn("Plugin not found for undeployment: {}", pluginId);
            return;
        }

        log.info("Undeploying plugin: {}", pluginId);

        try {
            // Mark as stopped
            state.setStatus(PluginStatus.STOPPED);

            // Stop hot reload watcher
            if (state.getDescriptor().isHotReloadEnabled()) {
                hotReloader.unwatch(pluginId);
            }

            // Wait for active requests
            int maxWaitSeconds = 30;
            int waited = 0;
            while (state.getActiveRequests() > 0 && waited < maxWaitSeconds) {
                Thread.sleep(100);
                waited++;
            }

            // Close instance
            state.getInstance().close();

            // Unload from runtime
            runtime.unloadPlugin(pluginId);

            log.info("Successfully undeployed plugin: {}", pluginId);
        } catch (Exception e) {
            log.error("Error undeploying plugin: {}", pluginId, e);
        }
    }

    /**
     * Get plugin state
     *
     * @param pluginId Plugin identifier
     * @return PluginState or null if not found
     */
    public PluginState getPluginState(String pluginId) {
        return plugins.get(pluginId);
    }

    /**
     * Check if plugin is deployed
     *
     * @param pluginId Plugin identifier
     * @return true if deployed
     */
    public boolean isPluginDeployed(String pluginId) {
        return plugins.containsKey(pluginId);
    }

    /**
     * Get count of deployed plugins
     *
     * @return Number of deployed plugins
     */
    public int getDeployedPluginCount() {
        return plugins.size();
    }

    private byte[] downloadPlugin(PluginDescriptor descriptor) throws IOException {
        String binaryUrl = descriptor.getBinaryUrl();

        if (binaryUrl.isEmpty()) {
            // Try to load from local path
            String sourcePath = descriptor.getSourcePath();
            if (!sourcePath.isEmpty()) {
                Path path = Paths.get(sourcePath);
                if (Files.exists(path)) {
                    return Files.readAllBytes(path);
                }
            }
            throw new IOException("No binary URL or source path specified");
        }

        // Download from registry
        return registry.downloadPlugin(descriptor);
    }

    private ValidationResult validateWasm(byte[] wasmBytes, PluginDescriptor descriptor) {
        ValidationResult result = new ValidationResult();

        // Check size
        if (wasmBytes.length == 0) {
            result.addError("WASM module is empty");
            return result;
        }

        // Verify checksum if provided
        String expectedSha256 = descriptor.getSha256();
        if (expectedSha256 != null && !expectedSha256.isEmpty()) {
            String actualSha256 = computeSha256(wasmBytes);
            if (!expectedSha256.equalsIgnoreCase(actualSha256)) {
                result.addError("SHA256 checksum mismatch. Expected: " + expectedSha256 + ", Got: " + actualSha256);
                return result;
            }
        }

        // Validate WASM header (magic number)
        if (wasmBytes.length < 4 ||
            wasmBytes[0] != 0x00 ||
            wasmBytes[1] != 0x61 ||
            wasmBytes[2] != 0x73 ||
            wasmBytes[3] != 0x6D) {
            result.addError("Invalid WASM magic number");
            return result;
        }

        result.setValid(true);
        return result;
    }

    private String computeSha256(byte[] data) {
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
            return "";
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }

        log.info("Shutting down Plugin Lifecycle Manager");
        closed = true;

        // Undeploy all plugins
        for (String pluginId : plugins.keySet()) {
            try {
                undeployPlugin(pluginId);
            } catch (Exception e) {
                log.error("Error undeploying plugin during shutdown: {}", pluginId, e);
            }
        }

        // Close hot reloader
        try {
            hotReloader.close();
        } catch (Exception e) {
            log.error("Error closing hot reloader", e);
        }

        log.info("Plugin Lifecycle Manager shutdown complete");
    }

    /**
     * Plugin status enum
     */
    public enum PluginStatus {
        LOADING,
        RUNNING,
        DRAINING,
        STOPPED,
        FAILED
    }

    /**
     * Validation result
     */
    public static class ValidationResult {
        private boolean valid = false;
        private final StringBuilder errors = new StringBuilder();

        public boolean isValid() {
            return valid;
        }

        public void setValid(boolean valid) {
            this.valid = valid;
        }

        public void addError(String error) {
            if (errors.length() > 0) {
                errors.append("; ");
            }
            errors.append(error);
        }

        public String getErrors() {
            return errors.toString();
        }
    }
}
