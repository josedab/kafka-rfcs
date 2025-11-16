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

import org.apache.kafka.common.config.ConfigDef;

/**
 * Configuration parameters for I/O operations.
 *
 * This class defines configuration keys for selecting and tuning
 * the I/O provider (NIO, io_uring, etc.).
 */
public class IoConfig {

    /**
     * Configuration key for selecting the I/O provider.
     *
     * Valid values:
     * - "auto": Automatically select the best available provider
     * - "nio": Force use of traditional NIO
     * - "iouring": Force use of io_uring (Linux only)
     *
     * Default: "auto"
     */
    public static final String IO_PROVIDER_CONFIG = "kafka.io.provider";
    public static final String IO_PROVIDER_DOC = "The I/O provider to use for network and file operations. " +
            "Valid values are 'auto' (automatically select the best available), 'nio' (traditional Java NIO), " +
            "or 'iouring' (Linux io_uring for high performance). " +
            "Default is 'auto', which will use io_uring on Linux 5.1+ if available, falling back to NIO otherwise.";
    public static final String IO_PROVIDER_DEFAULT = "auto";

    /**
     * Queue depth for io_uring submission/completion queues.
     *
     * This controls how many I/O operations can be queued at once.
     * Larger values allow for more batching but use more memory.
     *
     * Default: 256
     * Range: 16-4096
     */
    public static final String IOURING_QUEUE_DEPTH_CONFIG = "kafka.io.iouring.queue.depth";
    public static final String IOURING_QUEUE_DEPTH_DOC = "The depth of io_uring submission/completion queues. " +
            "Higher values allow for more I/O batching at the cost of memory usage. " +
            "Only used when io_uring provider is active.";
    public static final int IOURING_QUEUE_DEPTH_DEFAULT = 256;

    /**
     * Batch size for io_uring submissions.
     *
     * Controls how many operations to accumulate before submitting to the kernel.
     * Larger batches improve efficiency but may increase latency.
     *
     * Default: 32
     * Range: 1-queue_depth
     */
    public static final String IOURING_BATCH_SIZE_CONFIG = "kafka.io.iouring.batch.size";
    public static final String IOURING_BATCH_SIZE_DOC = "The maximum number of I/O operations to batch together " +
            "before submitting to io_uring. Larger batches reduce syscalls but may increase latency. " +
            "Only used when io_uring provider is active.";
    public static final int IOURING_BATCH_SIZE_DEFAULT = 32;

    /**
     * Enable SQPOLL mode for io_uring.
     *
     * SQPOLL mode uses a kernel thread to poll the submission queue,
     * eliminating the need for io_uring_enter syscalls. This can improve
     * performance but increases CPU usage.
     *
     * Default: false
     */
    public static final String IOURING_SQPOLL_ENABLED_CONFIG = "kafka.io.iouring.sqpoll.enabled";
    public static final String IOURING_SQPOLL_ENABLED_DOC = "Enable SQPOLL mode for io_uring, which uses a " +
            "dedicated kernel thread to poll the submission queue. This can reduce syscalls but increases CPU usage. " +
            "Only used when io_uring provider is active.";
    public static final boolean IOURING_SQPOLL_ENABLED_DEFAULT = false;

    /**
     * Enable IOPOLL mode for io_uring.
     *
     * IOPOLL mode polls for I/O completions instead of using interrupts.
     * This can reduce latency for high-speed devices (NVMe, etc.) but
     * increases CPU usage.
     *
     * Default: false
     */
    public static final String IOURING_IOPOLL_ENABLED_CONFIG = "kafka.io.iouring.iopoll.enabled";
    public static final String IOURING_IOPOLL_ENABLED_DOC = "Enable IOPOLL mode for io_uring, which polls for " +
            "I/O completions instead of using interrupts. This can reduce latency for fast devices but increases CPU usage. " +
            "Only used when io_uring provider is active. Requires root privileges.";
    public static final boolean IOURING_IOPOLL_ENABLED_DEFAULT = false;

    /**
     * Enables metrics collection for io_uring operations.
     *
     * Default: true
     */
    public static final String IOURING_METRICS_ENABLED_CONFIG = "kafka.io.iouring.metrics.enabled";
    public static final String IOURING_METRICS_ENABLED_DOC = "Enable collection of io_uring-specific metrics " +
            "such as queue utilization, syscall counts, and operation latencies.";
    public static final boolean IOURING_METRICS_ENABLED_DEFAULT = true;

    /**
     * Adds io_uring configuration definitions to a ConfigDef.
     *
     * @param config the ConfigDef to add definitions to
     * @return the modified ConfigDef
     */
    public static ConfigDef addIoConfigDefinitions(ConfigDef config) {
        config.define(
                IO_PROVIDER_CONFIG,
                ConfigDef.Type.STRING,
                IO_PROVIDER_DEFAULT,
                ConfigDef.ValidString.in("auto", "nio", "iouring"),
                ConfigDef.Importance.MEDIUM,
                IO_PROVIDER_DOC
        );

        config.define(
                IOURING_QUEUE_DEPTH_CONFIG,
                ConfigDef.Type.INT,
                IOURING_QUEUE_DEPTH_DEFAULT,
                ConfigDef.Range.between(16, 4096),
                ConfigDef.Importance.LOW,
                IOURING_QUEUE_DEPTH_DOC
        );

        config.define(
                IOURING_BATCH_SIZE_CONFIG,
                ConfigDef.Type.INT,
                IOURING_BATCH_SIZE_DEFAULT,
                ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.LOW,
                IOURING_BATCH_SIZE_DOC
        );

        config.define(
                IOURING_SQPOLL_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                IOURING_SQPOLL_ENABLED_DEFAULT,
                ConfigDef.Importance.LOW,
                IOURING_SQPOLL_ENABLED_DOC
        );

        config.define(
                IOURING_IOPOLL_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                IOURING_IOPOLL_ENABLED_DEFAULT,
                ConfigDef.Importance.LOW,
                IOURING_IOPOLL_ENABLED_DOC
        );

        config.define(
                IOURING_METRICS_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                IOURING_METRICS_ENABLED_DEFAULT,
                ConfigDef.Importance.LOW,
                IOURING_METRICS_ENABLED_DOC
        );

        return config;
    }

    // Prevent instantiation
    private IoConfig() {
    }
}
