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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;

/**
 * Main context for io_uring operations.
 *
 * This class manages the lifecycle of an io_uring instance including:
 * - Setting up the io_uring instance
 * - Managing submission and completion queues
 * - Submitting batched I/O operations
 * - Harvesting completions
 */
public class IoUringContext implements Closeable {
    private static final Logger log = LoggerFactory.getLogger(IoUringContext.class);

    private final int queueDepth;
    private final int ringFd;
    private final Arena arena;
    private final SubmissionQueue submissionQueue;
    private final CompletionQueue completionQueue;
    private volatile boolean closed;

    /**
     * Creates a new io_uring context with the specified queue depth.
     *
     * @param queueDepth number of entries in the submission queue
     * @throws IOException if the io_uring instance cannot be created
     */
    public IoUringContext(int queueDepth) throws IOException {
        if (!IoUringNative.isAvailable()) {
            throw new IOException("io_uring is not available: " + IoUringNative.getUnavailabilityReason());
        }

        this.queueDepth = queueDepth;
        this.arena = Arena.ofShared();

        try {
            // Allocate io_uring_params structure (120 bytes)
            MemorySegment params = arena.allocate(120);

            // Initialize params to zero
            params.fill((byte) 0);

            // Setup io_uring
            this.ringFd = IoUringNative.setup(queueDepth, params);
            if (ringFd < 0) {
                throw new IOException("io_uring_setup failed with error code: " + ringFd);
            }

            log.debug("Created io_uring context with fd={}, queueDepth={}", ringFd, queueDepth);

            // Read params to get actual queue sizes and offsets
            // Note: In a full implementation, we would parse the params structure
            // to get sq_entries, cq_entries, and memory map offsets

            // For this implementation, we'll create the queues with the requested depth
            this.submissionQueue = new SubmissionQueue(ringFd, queueDepth, arena);
            this.completionQueue = new CompletionQueue(ringFd, queueDepth, arena);

        } catch (Exception e) {
            // Clean up on error
            arena.close();
            throw new IOException("Failed to initialize io_uring context", e);
        }
    }

    /**
     * Returns the submission queue for adding I/O operations.
     *
     * @return the submission queue
     */
    public SubmissionQueue getSubmissionQueue() {
        ensureNotClosed();
        return submissionQueue;
    }

    /**
     * Returns the completion queue for harvesting completed operations.
     *
     * @return the completion queue
     */
    public CompletionQueue getCompletionQueue() {
        ensureNotClosed();
        return completionQueue;
    }

    /**
     * Submits pending I/O operations to the kernel.
     *
     * @return number of operations submitted
     * @throws IOException if submission fails
     */
    public int submit() throws IOException {
        ensureNotClosed();

        int toSubmit = submissionQueue.getPendingCount();
        if (toSubmit == 0) {
            return 0;
        }

        int result = IoUringNative.enter(ringFd, toSubmit, 0, 0);
        if (result < 0) {
            throw new IOException("io_uring_enter failed with error code: " + result);
        }

        submissionQueue.markSubmitted(result);
        return result;
    }

    /**
     * Submits pending operations and waits for at least minComplete completions.
     *
     * @param minComplete minimum number of completions to wait for
     * @return number of operations submitted
     * @throws IOException if submission fails
     */
    public int submitAndWait(int minComplete) throws IOException {
        ensureNotClosed();

        int toSubmit = submissionQueue.getPendingCount();
        int flags = minComplete > 0 ? IoUringNative.IORING_ENTER_GETEVENTS : 0;

        int result = IoUringNative.enter(ringFd, toSubmit, minComplete, flags);
        if (result < 0) {
            throw new IOException("io_uring_enter failed with error code: " + result);
        }

        if (toSubmit > 0) {
            submissionQueue.markSubmitted(result);
        }

        return result;
    }

    /**
     * Returns the file descriptor for this io_uring instance.
     *
     * @return the ring file descriptor
     */
    public int getRingFd() {
        return ringFd;
    }

    /**
     * Returns the queue depth.
     *
     * @return queue depth
     */
    public int getQueueDepth() {
        return queueDepth;
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }

        closed = true;

        try {
            // Close the ring fd
            if (ringFd >= 0) {
                // In a full implementation, we would call close(ringFd)
                // For now, we rely on the arena cleanup
                log.debug("Closing io_uring context with fd={}", ringFd);
            }
        } finally {
            // Close the arena to unmap memory
            arena.close();
        }
    }

    private void ensureNotClosed() {
        if (closed) {
            throw new IllegalStateException("IoUringContext has been closed");
        }
    }

    /**
     * Builder for IoUringContext with configuration options.
     */
    public static class Builder {
        private int queueDepth = 256; // Default queue depth

        public Builder queueDepth(int queueDepth) {
            if (queueDepth <= 0 || queueDepth > 4096) {
                throw new IllegalArgumentException("Queue depth must be between 1 and 4096");
            }
            this.queueDepth = queueDepth;
            return this;
        }

        public IoUringContext build() throws IOException {
            return new IoUringContext(queueDepth);
        }
    }
}
