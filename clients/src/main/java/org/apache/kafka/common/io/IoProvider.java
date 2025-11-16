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

import org.apache.kafka.common.memory.MemoryPool;
import org.apache.kafka.common.metrics.Sensor;
import org.apache.kafka.common.network.ChannelBuilder;
import org.apache.kafka.common.network.Selectable;
import org.apache.kafka.common.record.FileRecords;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.Time;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.util.Map;

/**
 * Abstraction for I/O operations in Kafka. This interface allows for different
 * I/O implementations (e.g., traditional NIO, io_uring) to be plugged in
 * without changing the application logic.
 *
 * Implementations of this interface provide:
 * - Network I/O via Selectable
 * - File I/O via FileRecords
 * - Feature detection and availability checking
 */
public interface IoProvider {

    /**
     * Returns the name of this I/O provider.
     *
     * @return the provider name (e.g., "NIO", "io_uring")
     */
    String name();

    /**
     * Creates a network selector for multiplexing I/O operations.
     *
     * @param maxReceiveSize maximum size of a single receive buffer
     * @param connectionMaxIdleMs idle timeout for connections
     * @param failedAuthenticationDelayMs delay after failed authentication
     * @param metrics metrics for tracking I/O operations
     * @param time time source for timeouts
     * @param metricGrpPrefix metric group prefix
     * @param metricTags additional metric tags
     * @param metricsPerConnection whether to track per-connection metrics
     * @param channelBuilder builder for creating channels
     * @param memoryPool pool for allocating receive buffers
     * @param logContext logging context
     * @return a new Selectable instance
     * @throws IOException if the selector cannot be created
     */
    Selectable createSelector(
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
    ) throws IOException;

    /**
     * Opens a FileRecords instance for the given file and channel.
     *
     * @param file the file to open
     * @param channel the file channel
     * @param mutable whether the file is mutable
     * @param fileAlreadyExists whether the file already exists
     * @param initFileSize initial file size for new files
     * @param preallocate whether to preallocate the file
     * @return a FileRecords instance
     * @throws IOException if the file cannot be opened
     */
    FileRecords openFileRecords(
            File file,
            FileChannel channel,
            boolean mutable,
            boolean fileAlreadyExists,
            int initFileSize,
            boolean preallocate
    ) throws IOException;

    /**
     * Checks if this I/O provider is available on the current system.
     *
     * @return true if the provider is available and can be used
     */
    boolean isAvailable();

    /**
     * Returns a description of why this provider is not available,
     * or null if it is available.
     *
     * @return error message or null
     */
    String unavailabilityReason();

    /**
     * Returns the priority of this provider. Higher values indicate higher priority.
     * Used when selecting the best available provider.
     *
     * @return priority value (higher is better)
     */
    int priority();

    /**
     * Closes this provider and releases any resources.
     */
    void close();
}
