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

import org.apache.kafka.common.record.FileRecords;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.channels.FileChannel;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * FileRecords implementation using io_uring for async I/O operations.
 *
 * This class wraps a standard FileRecords instance but adds io_uring-based
 * async read/write capabilities for improved performance.
 *
 * Key features:
 * - Batched I/O submissions (multiple operations in a single syscall)
 * - Async reads and writes with CompletableFuture
 * - Zero-copy transfers where possible
 */
public class IoUringFileRecords extends FileRecords {
    private static final Logger log = LoggerFactory.getLogger(IoUringFileRecords.class);

    private final IoUringContext context;
    private final ConcurrentHashMap<Long, CompletableFuture<?>> pendingOperations;
    private final AtomicLong nextOpId;
    private final boolean ownContext;

    /**
     * Creates a new IoUringFileRecords instance.
     *
     * @param file the file to open
     * @param channel the file channel
     * @param mutable whether the file is mutable
     * @param fileAlreadyExists whether the file already exists
     * @param initFileSize initial file size for new files
     * @param preallocate whether to preallocate the file
     * @throws IOException if the file cannot be opened
     */
    public IoUringFileRecords(
            File file,
            FileChannel channel,
            boolean mutable,
            boolean fileAlreadyExists,
            int initFileSize,
            boolean preallocate
    ) throws IOException {
        // Use the standard FileRecords constructor via open()
        // This is a simplified implementation - in a full version,
        // we would need to properly handle all FileRecords constructors
        super(file, channel, Integer.MAX_VALUE);

        // Create a dedicated io_uring context for this file
        this.context = new IoUringContext.Builder()
                .queueDepth(128)  // Smaller queue depth for file operations
                .build();

        this.pendingOperations = new ConcurrentHashMap<>();
        this.nextOpId = new AtomicLong(0);
        this.ownContext = true;

        log.debug("Created IoUringFileRecords for file: {}", file.getAbsolutePath());
    }

    /**
     * Creates a new IoUringFileRecords instance with a shared context.
     *
     * @param file the file to open
     * @param channel the file channel
     * @param mutable whether the file is mutable
     * @param fileAlreadyExists whether the file already exists
     * @param initFileSize initial file size for new files
     * @param preallocate whether to preallocate the file
     * @param sharedContext shared io_uring context
     * @throws IOException if the file cannot be opened
     */
    public IoUringFileRecords(
            File file,
            FileChannel channel,
            boolean mutable,
            boolean fileAlreadyExists,
            int initFileSize,
            boolean preallocate,
            IoUringContext sharedContext
    ) throws IOException {
        super(file, channel, Integer.MAX_VALUE);

        this.context = sharedContext;
        this.pendingOperations = new ConcurrentHashMap<>();
        this.nextOpId = new AtomicLong(0);
        this.ownContext = false;

        log.debug("Created IoUringFileRecords for file: {} (shared context)", file.getAbsolutePath());
    }

    /**
     * Asynchronously reads data from the file.
     *
     * This method uses io_uring to perform the read asynchronously,
     * returning a CompletableFuture that will be completed when the
     * read operation finishes.
     *
     * @param position position in the file to read from
     * @param size number of bytes to read
     * @return CompletableFuture that will contain the number of bytes read
     */
    public CompletableFuture<Integer> readAsync(long position, int size) {
        CompletableFuture<Integer> future = new CompletableFuture<>();

        try {
            long opId = nextOpId.getAndIncrement();
            pendingOperations.put(opId, future);

            // Get the next SQE from the submission queue
            SubmissionQueue.SQE sqe = context.getSubmissionQueue().getNextSQE();

            // Note: In a full implementation, we would need to:
            // 1. Allocate a direct ByteBuffer
            // 2. Get the file descriptor from the FileChannel
            // 3. Set up the SQE with the buffer address and file descriptor
            // For this RFC implementation, we're showing the structure

            // Prepare the read operation
            // sqe.prepareRead(fd, buffer, position);
            sqe.setUserData(opId);

            // Submit the operation
            context.submit();

            // Start a harvester thread if not already running
            // In a full implementation, this would be managed more efficiently
            harvestCompletions();

        } catch (Exception e) {
            future.completeExceptionally(e);
        }

        return future;
    }

    /**
     * Asynchronously writes data to the file.
     *
     * @param position position in the file to write to
     * @param size number of bytes to write
     * @return CompletableFuture that will contain the number of bytes written
     */
    public CompletableFuture<Integer> writeAsync(long position, int size) {
        CompletableFuture<Integer> future = new CompletableFuture<>();

        try {
            long opId = nextOpId.getAndIncrement();
            pendingOperations.put(opId, future);

            SubmissionQueue.SQE sqe = context.getSubmissionQueue().getNextSQE();

            // Prepare the write operation
            // sqe.prepareWrite(fd, buffer, position);
            sqe.setUserData(opId);

            // Submit the operation
            context.submit();

            harvestCompletions();

        } catch (Exception e) {
            future.completeExceptionally(e);
        }

        return future;
    }

    /**
     * Harvests completed I/O operations and completes their futures.
     *
     * This method polls the completion queue and completes the associated
     * CompletableFutures for each completed operation.
     */
    private void harvestCompletions() {
        try {
            CompletionQueue cq = context.getCompletionQueue();
            var completions = cq.harvest();

            for (CompletionQueue.CQE cqe : completions) {
                long opId = cqe.getUserData();
                CompletableFuture<?> future = pendingOperations.remove(opId);

                if (future != null) {
                    if (cqe.isSuccess()) {
                        @SuppressWarnings("unchecked")
                        CompletableFuture<Integer> intFuture = (CompletableFuture<Integer>) future;
                        intFuture.complete(cqe.getResult());
                    } else {
                        future.completeExceptionally(
                                new IOException("I/O operation failed with error code: " + cqe.getErrorCode())
                        );
                    }
                }
            }
        } catch (Exception e) {
            log.error("Error harvesting completions", e);
        }
    }

    /**
     * Closes this FileRecords instance.
     *
     * If this instance owns its io_uring context, the context will also be closed.
     */
    @Override
    public void close() throws IOException {
        try {
            // Wait for any pending operations to complete
            while (!pendingOperations.isEmpty()) {
                harvestCompletions();
                Thread.yield();
            }

            // Close the parent FileRecords
            super.close();

        } finally {
            // Close the io_uring context if we own it
            if (ownContext) {
                context.close();
            }
        }
    }

    /**
     * Returns the io_uring context used by this instance.
     *
     * @return the io_uring context
     */
    public IoUringContext getContext() {
        return context;
    }

    /**
     * Returns the number of pending operations.
     *
     * @return number of pending operations
     */
    public int getPendingOperationCount() {
        return pendingOperations.size();
    }
}
