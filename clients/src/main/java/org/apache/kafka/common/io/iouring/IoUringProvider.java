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
package org.apache.kafka.common.io.iouring;

import org.apache.kafka.common.io.IoProvider;
import org.apache.kafka.common.memory.MemoryPool;
import org.apache.kafka.common.network.ChannelBuilder;
import org.apache.kafka.common.network.Selectable;
import org.apache.kafka.common.record.FileRecords;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.util.Map;

/**
 * io_uring-based I/O provider for Linux systems.
 *
 * This provider leverages Linux's io_uring interface for high-performance
 * async I/O operations, reducing syscall overhead and context switches.
 *
 * Requires:
 * - Linux kernel 5.1+ (5.10+ recommended)
 * - JDK 21+ with Project Panama support
 */
public class IoUringProvider implements IoProvider {
    private static final Logger log = LoggerFactory.getLogger(IoUringProvider.class);

    // Default queue depth for io_uring
    private static final int DEFAULT_QUEUE_DEPTH = 256;

    private final boolean available;
    private final String unavailabilityReason;

    public IoUringProvider() {
        // Check availability
        if (!IoUringNative.isAvailable()) {
            this.available = false;
            this.unavailabilityReason = IoUringNative.getUnavailabilityReason();
            log.debug("io_uring provider not available: {}", unavailabilityReason);
        } else {
            this.available = true;
            this.unavailabilityReason = null;
            log.info("io_uring provider initialized successfully");
        }
    }

    @Override
    public String name() {
        return "io_uring";
    }

    @Override
    public Selectable createSelector(
            int maxReceiveSize,
            long connectionMaxIdleMs,
            int failedAuthenticationDelayMs,
            Map<String, String> metrics,
            Time time,
            String metricGrpPrefix,
            Map<String, String> metricTags,
            boolean metricsPerConnection,
            ChannelBuilder channelBuilder,
            MemoryPool memoryPool,
            LogContext logContext
    ) throws IOException {
        ensureAvailable();

        log.debug("Creating io_uring selector with queueDepth={}", DEFAULT_QUEUE_DEPTH);

        return new IoUringSelector(
                maxReceiveSize,
                connectionMaxIdleMs,
                failedAuthenticationDelayMs,
                metrics,
                time,
                metricGrpPrefix,
                metricTags,
                metricsPerConnection,
                channelBuilder,
                memoryPool,
                logContext,
                DEFAULT_QUEUE_DEPTH
        );
    }

    @Override
    public FileRecords openFileRecords(
            File file,
            FileChannel channel,
            boolean mutable,
            boolean fileAlreadyExists,
            int initFileSize,
            boolean preallocate
    ) throws IOException {
        ensureAvailable();

        log.debug("Opening file records with io_uring: {}", file.getAbsolutePath());

        return new IoUringFileRecords(
                file,
                channel,
                mutable,
                fileAlreadyExists,
                initFileSize,
                preallocate
        );
    }

    @Override
    public boolean isAvailable() {
        return available;
    }

    @Override
    public String unavailabilityReason() {
        return unavailabilityReason;
    }

    @Override
    public int priority() {
        // Higher priority than NIO (which has priority 0)
        return 100;
    }

    @Override
    public void close() {
        // Nothing to close at the provider level
        // Individual contexts/selectors will be closed separately
    }

    private void ensureAvailable() throws IOException {
        if (!available) {
            throw new IOException("io_uring provider is not available: " + unavailabilityReason);
        }
    }
}
