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

import java.io.IOException;
import java.nio.file.*;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Manages hot reloading of WASM plugins by watching for file changes
 */
public class HotReloadManager implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(HotReloadManager.class);

    private final Map<String, WatchKey> watchers = new HashMap<>();
    private final Map<String, ReloadCallback> callbacks = new HashMap<>();
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "wasm-hot-reload-watcher");
        t.setDaemon(true);
        return t;
    });
    private volatile boolean closed = false;
    private WatchService watchService;

    @FunctionalInterface
    public interface ReloadCallback {
        void onReload(byte[] newWasmBytes) throws WasmException;
    }

    public HotReloadManager() {
        try {
            this.watchService = FileSystems.getDefault().newWatchService();
            startWatching();
        } catch (IOException e) {
            log.error("Failed to initialize watch service", e);
        }
    }

    /**
     * Watch a path for changes and trigger reload
     *
     * @param pluginId Plugin identifier
     * @param path Path to watch
     * @param callback Callback to invoke on reload
     */
    public void watch(String pluginId, String path, ReloadCallback callback) {
        if (watchService == null) {
            log.warn("Watch service not available, hot reload disabled for: {}", pluginId);
            return;
        }

        try {
            Path watchPath = Paths.get(path);
            Path directory = watchPath.getParent();
            if (directory == null) {
                directory = Paths.get(".");
            }

            WatchKey key = directory.register(
                watchService,
                StandardWatchEventKinds.ENTRY_MODIFY,
                StandardWatchEventKinds.ENTRY_CREATE
            );

            watchers.put(pluginId, key);
            callbacks.put(pluginId, callback);

            log.info("Watching path for hot reload: {} (plugin: {})", path, pluginId);
        } catch (IOException e) {
            log.error("Failed to watch path for plugin: {}", pluginId, e);
        }
    }

    /**
     * Stop watching a plugin
     *
     * @param pluginId Plugin identifier
     */
    public void unwatch(String pluginId) {
        WatchKey key = watchers.remove(pluginId);
        if (key != null) {
            key.cancel();
        }
        callbacks.remove(pluginId);
        log.info("Stopped watching plugin: {}", pluginId);
    }

    private void startWatching() {
        executor.submit(() -> {
            while (!closed) {
                try {
                    WatchKey key = watchService.poll(1, TimeUnit.SECONDS);
                    if (key == null) {
                        continue;
                    }

                    for (WatchEvent<?> event : key.pollEvents()) {
                        WatchEvent.Kind<?> kind = event.kind();

                        if (kind == StandardWatchEventKinds.OVERFLOW) {
                            continue;
                        }

                        @SuppressWarnings("unchecked")
                        WatchEvent<Path> ev = (WatchEvent<Path>) event;
                        Path filename = ev.context();

                        // Find which plugin this is for
                        for (Map.Entry<String, WatchKey> entry : watchers.entrySet()) {
                            if (entry.getValue().equals(key)) {
                                String pluginId = entry.getKey();
                                ReloadCallback callback = callbacks.get(pluginId);

                                if (callback != null) {
                                    log.info("Detected change for plugin: {}, file: {}", pluginId, filename);

                                    // In real implementation, we would:
                                    // 1. Read the new file contents
                                    // 2. Rebuild if necessary
                                    // 3. Call the callback with new bytes

                                    // For now, we just log
                                    log.debug("Hot reload triggered for plugin: {}", pluginId);
                                }
                                break;
                            }
                        }
                    }

                    boolean valid = key.reset();
                    if (!valid) {
                        // Key is no longer valid, remove it
                        watchers.values().remove(key);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    log.error("Error in hot reload watcher", e);
                }
            }
        });
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }

        log.info("Shutting down Hot Reload Manager");
        closed = true;

        // Cancel all watchers
        for (WatchKey key : watchers.values()) {
            key.cancel();
        }
        watchers.clear();
        callbacks.clear();

        // Shutdown executor
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // Close watch service
        if (watchService != null) {
            try {
                watchService.close();
            } catch (IOException e) {
                log.error("Error closing watch service", e);
            }
        }

        log.info("Hot Reload Manager shutdown complete");
    }
}
