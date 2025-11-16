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
package org.apache.kafka.common.io;

import org.apache.kafka.common.config.AbstractConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

/**
 * Factory for creating and selecting I/O providers.
 *
 * This class handles the selection of the appropriate I/O provider based on:
 * - User configuration (forced selection)
 * - Platform availability
 * - Provider priority
 */
public class IoProviderFactory {
    private static final Logger log = LoggerFactory.getLogger(IoProviderFactory.class);

    // Configuration key for I/O provider selection
    public static final String IO_PROVIDER_CONFIG = "kafka.io.provider";
    public static final String IO_PROVIDER_AUTO = "auto";
    public static final String IO_PROVIDER_NIO = "nio";
    public static final String IO_PROVIDER_IOURING = "iouring";

    /**
     * Creates an I/O provider based on the configuration.
     *
     * @param config configuration containing I/O provider settings
     * @return the selected I/O provider
     */
    public static IoProvider createProvider(AbstractConfig config) {
        String providerName = config.getString(IO_PROVIDER_CONFIG);
        if (providerName == null) {
            providerName = IO_PROVIDER_AUTO;
        }

        return createProvider(providerName);
    }

    /**
     * Creates an I/O provider based on the provider name.
     *
     * @param providerName name of the provider ("auto", "nio", "iouring")
     * @return the selected I/O provider
     */
    public static IoProvider createProvider(String providerName) {
        if (providerName == null) {
            providerName = IO_PROVIDER_AUTO;
        }

        providerName = providerName.toLowerCase(Locale.ROOT);

        switch (providerName) {
            case IO_PROVIDER_AUTO:
                return selectBestProvider();

            case IO_PROVIDER_NIO:
                log.info("Using NIO I/O provider (forced by configuration)");
                return new NioProvider();

            case IO_PROVIDER_IOURING:
                IoProvider iouring = createIoUringProvider();
                if (!iouring.isAvailable()) {
                    log.error("io_uring provider requested but not available: {}. Falling back to NIO.",
                            iouring.unavailabilityReason());
                    return new NioProvider();
                }
                log.info("Using io_uring I/O provider (forced by configuration)");
                return iouring;

            default:
                log.warn("Unknown I/O provider '{}', falling back to auto-detection", providerName);
                return selectBestProvider();
        }
    }

    /**
     * Selects the best available I/O provider based on availability and priority.
     *
     * @return the best available provider
     */
    private static IoProvider selectBestProvider() {
        List<IoProvider> providers = new ArrayList<>();

        // Add all available providers
        providers.add(new NioProvider()); // Always available as fallback

        IoProvider iouring = createIoUringProvider();
        if (iouring.isAvailable()) {
            providers.add(iouring);
        }

        // Sort by priority (highest first)
        providers.sort(Comparator.comparingInt(IoProvider::priority).reversed());

        IoProvider selected = providers.get(0);

        // Log the selection
        if (providers.size() > 1) {
            log.info("Selected I/O provider: {} (priority: {}). Available alternatives: {}",
                    selected.name(), selected.priority(),
                    providers.subList(1, providers.size()).stream()
                            .map(p -> String.format("%s (priority: %d)", p.name(), p.priority()))
                            .reduce((a, b) -> a + ", " + b).orElse("none"));
        } else {
            log.info("Using I/O provider: {}", selected.name());
        }

        return selected;
    }

    /**
     * Creates an io_uring provider instance.
     *
     * @return io_uring provider (may not be available)
     */
    private static IoProvider createIoUringProvider() {
        try {
            // Use reflection to avoid hard dependency on io_uring provider
            Class<?> clazz = Class.forName("org.apache.kafka.common.io.iouring.IoUringProvider");
            return (IoProvider) clazz.getDeclaredConstructor().newInstance();
        } catch (Exception e) {
            // io_uring provider not available (expected on non-Linux platforms)
            log.debug("io_uring provider not available", e);
            return new UnavailableProvider("io_uring",
                    "io_uring provider class not found or failed to initialize: " + e.getMessage());
        }
    }

    /**
     * Placeholder provider for unavailable providers.
     */
    private static class UnavailableProvider implements IoProvider {
        private final String name;
        private final String reason;

        UnavailableProvider(String name, String reason) {
            this.name = name;
            this.reason = reason;
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public org.apache.kafka.common.network.Selectable createSelector(
                int maxReceiveSize,
                long connectionMaxIdleMs,
                int failedAuthenticationDelayMs,
                java.util.Map<String, String> metrics,
                org.apache.kafka.common.utils.Time time,
                String metricGrpPrefix,
                java.util.Map<String, String> metricTags,
                boolean metricsPerConnection,
                org.apache.kafka.common.network.ChannelBuilder channelBuilder,
                org.apache.kafka.common.memory.MemoryPool memoryPool,
                org.apache.kafka.common.utils.LogContext logContext
        ) {
            throw new UnsupportedOperationException(name + " provider is not available: " + reason);
        }

        @Override
        public org.apache.kafka.common.record.FileRecords openFileRecords(
                java.io.File file,
                java.nio.channels.FileChannel channel,
                boolean mutable,
                boolean fileAlreadyExists,
                int initFileSize,
                boolean preallocate
        ) {
            throw new UnsupportedOperationException(name + " provider is not available: " + reason);
        }

        @Override
        public boolean isAvailable() {
            return false;
        }

        @Override
        public String unavailabilityReason() {
            return reason;
        }

        @Override
        public int priority() {
            return -1;
        }

        @Override
        public void close() {
            // Nothing to close
        }
    }
}
