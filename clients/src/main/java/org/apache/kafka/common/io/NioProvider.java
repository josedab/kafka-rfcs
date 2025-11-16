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
import org.apache.kafka.common.network.ChannelBuilder;
import org.apache.kafka.common.network.Selectable;
import org.apache.kafka.common.network.Selector;
import org.apache.kafka.common.record.FileRecords;
import org.apache.kafka.common.utils.LogContext;
import org.apache.kafka.common.utils.Time;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.util.Map;

/**
 * Traditional NIO-based I/O provider.
 *
 * This is the default and fallback provider that uses Java's standard
 * NIO (New I/O) APIs for network and file operations.
 */
public class NioProvider implements IoProvider {

    @Override
    public String name() {
        return "NIO";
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
        return new Selector(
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
                logContext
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
        return FileRecords.open(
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
        return true; // NIO is always available
    }

    @Override
    public String unavailabilityReason() {
        return null; // Always available
    }

    @Override
    public int priority() {
        return 0; // Lowest priority, used as fallback
    }

    @Override
    public void close() {
        // Nothing to close for NIO provider
    }
}
