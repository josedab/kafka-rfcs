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

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;
import java.util.ArrayList;
import java.util.List;

/**
 * Completion Queue (CQ) for io_uring.
 *
 * The completion queue is a ring buffer used by the kernel to notify userspace
 * of completed I/O operations. Completions are received as Completion Queue
 * Entries (CQEs).
 */
public class CompletionQueue {
    // Size of a CQE structure (16 bytes)
    private static final int CQE_SIZE = 16;

    // Offsets within CQE structure
    private static final int CQE_USER_DATA_OFFSET = 0;
    private static final int CQE_RES_OFFSET = 8;
    private static final int CQE_FLAGS_OFFSET = 12;

    private final int ringFd;
    private final int queueDepth;
    private final MemorySegment cqes;
    private int head;
    private int tail;

    /**
     * Creates a new completion queue.
     *
     * @param ringFd io_uring file descriptor
     * @param queueDepth size of the queue
     * @param arena memory arena for allocation
     */
    public CompletionQueue(int ringFd, int queueDepth, Arena arena) {
        this.ringFd = ringFd;
        this.queueDepth = queueDepth;

        // Allocate memory for all CQEs
        // In a full implementation, this would be mmapped from the kernel
        this.cqes = arena.allocate((long) CQE_SIZE * queueDepth);

        this.head = 0;
        this.tail = 0;
    }

    /**
     * Harvests completed operations from the queue.
     *
     * @return list of completed operations
     */
    public List<CQE> harvest() {
        List<CQE> completions = new ArrayList<>();

        // In a full implementation, we would read the tail from kernel memory
        // For now, we'll simulate by checking if there are any completions

        while (head != tail) {
            int index = head % queueDepth;
            MemorySegment cqe = cqes.asSlice((long) index * CQE_SIZE, CQE_SIZE);

            long userData = cqe.get(ValueLayout.JAVA_LONG, CQE_USER_DATA_OFFSET);
            int res = cqe.get(ValueLayout.JAVA_INT, CQE_RES_OFFSET);
            int flags = cqe.get(ValueLayout.JAVA_INT, CQE_FLAGS_OFFSET);

            completions.add(new CQE(userData, res, flags));

            head++;
        }

        return completions;
    }

    /**
     * Checks if there are any completions available.
     *
     * @return true if completions are available
     */
    public boolean hasCompletions() {
        return head != tail;
    }

    /**
     * Returns the number of available completions.
     *
     * @return number of completions
     */
    public int getCompletionCount() {
        return tail - head;
    }

    /**
     * Updates the tail pointer (simulates kernel writing completions).
     * This is for testing/simulation purposes.
     *
     * @param count number of new completions
     */
    void addCompletions(int count) {
        tail += count;
    }

    /**
     * Completion Queue Entry (CQE).
     *
     * Represents a completed I/O operation with its result.
     */
    public static class CQE {
        private final long userData;
        private final int result;
        private final int flags;

        CQE(long userData, int result, int flags) {
            this.userData = userData;
            this.result = result;
            this.flags = flags;
        }

        /**
         * Returns the user data that was set when submitting the operation.
         *
         * @return user data
         */
        public long getUserData() {
            return userData;
        }

        /**
         * Returns the result of the operation.
         * - Positive values indicate success (e.g., bytes transferred)
         * - Negative values indicate errors (errno)
         *
         * @return operation result
         */
        public int getResult() {
            return result;
        }

        /**
         * Returns flags associated with the completion.
         *
         * @return completion flags
         */
        public int getFlags() {
            return flags;
        }

        /**
         * Checks if the operation was successful.
         *
         * @return true if successful
         */
        public boolean isSuccess() {
            return result >= 0;
        }

        /**
         * Checks if the operation resulted in an error.
         *
         * @return true if error
         */
        public boolean isError() {
            return result < 0;
        }

        /**
         * Returns the error code (errno) if the operation failed.
         *
         * @return error code, or 0 if successful
         */
        public int getErrorCode() {
            return result < 0 ? -result : 0;
        }

        @Override
        public String toString() {
            return String.format("CQE{userData=%d, result=%d, flags=0x%x}", userData, result, flags);
        }
    }
}
