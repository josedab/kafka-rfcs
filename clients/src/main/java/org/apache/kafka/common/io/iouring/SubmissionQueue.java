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
import java.nio.ByteBuffer;

/**
 * Submission Queue (SQ) for io_uring.
 *
 * The submission queue is a ring buffer used to submit I/O operations to the kernel.
 * Operations are added to the queue by filling in Submission Queue Entries (SQEs).
 */
public class SubmissionQueue {
    // Size of an SQE structure (64 bytes)
    private static final int SQE_SIZE = 64;

    // Offsets within SQE structure
    private static final int SQE_OPCODE_OFFSET = 0;
    private static final int SQE_FLAGS_OFFSET = 1;
    private static final int SQE_IOPRIO_OFFSET = 2;
    private static final int SQE_FD_OFFSET = 4;
    private static final int SQE_OFF_OFFSET = 8;
    private static final int SQE_ADDR_OFFSET = 16;
    private static final int SQE_LEN_OFFSET = 24;
    private static final int SQE_USER_DATA_OFFSET = 32;

    private final int ringFd;
    private final int queueDepth;
    private final MemorySegment sqes;
    private int head;
    private int tail;
    private int pending;

    /**
     * Creates a new submission queue.
     *
     * @param ringFd io_uring file descriptor
     * @param queueDepth size of the queue
     * @param arena memory arena for allocation
     */
    public SubmissionQueue(int ringFd, int queueDepth, Arena arena) {
        this.ringFd = ringFd;
        this.queueDepth = queueDepth;

        // Allocate memory for all SQEs
        // In a full implementation, this would be mmapped from the kernel
        this.sqes = arena.allocate((long) SQE_SIZE * queueDepth);

        this.head = 0;
        this.tail = 0;
        this.pending = 0;
    }

    /**
     * Gets the next available SQE for filling.
     *
     * @return SQE builder for the next entry
     * @throws IllegalStateException if the queue is full
     */
    public SQE getNextSQE() {
        if (isFull()) {
            throw new IllegalStateException("Submission queue is full");
        }

        int index = tail % queueDepth;
        MemorySegment sqe = sqes.asSlice((long) index * SQE_SIZE, SQE_SIZE);

        // Clear the SQE
        sqe.fill((byte) 0);

        pending++;
        tail++;

        return new SQE(sqe);
    }

    /**
     * Returns the number of pending (unsubmitted) operations.
     *
     * @return number of pending operations
     */
    public int getPendingCount() {
        return pending;
    }

    /**
     * Marks operations as submitted.
     *
     * @param count number of operations that were submitted
     */
    public void markSubmitted(int count) {
        if (count > pending) {
            throw new IllegalArgumentException("Cannot mark more operations as submitted than are pending");
        }
        head += count;
        pending -= count;
    }

    /**
     * Checks if the queue is full.
     *
     * @return true if the queue is full
     */
    public boolean isFull() {
        return pending >= queueDepth;
    }

    /**
     * Returns the number of available slots in the queue.
     *
     * @return available slots
     */
    public int getAvailableSlots() {
        return queueDepth - pending;
    }

    /**
     * Submission Queue Entry (SQE) builder.
     *
     * This class provides a fluent interface for setting up an SQE.
     */
    public static class SQE {
        private final MemorySegment sqe;

        SQE(MemorySegment sqe) {
            this.sqe = sqe;
        }

        /**
         * Prepares a read operation.
         *
         * @param fd file descriptor to read from
         * @param buffer buffer to read into
         * @param offset offset in the file
         * @return this SQE
         */
        public SQE prepareRead(int fd, ByteBuffer buffer, long offset) {
            sqe.set(ValueLayout.JAVA_BYTE, SQE_OPCODE_OFFSET, IoUringNative.IORING_OP_READ);
            sqe.set(ValueLayout.JAVA_INT, SQE_FD_OFFSET, fd);
            sqe.set(ValueLayout.JAVA_LONG, SQE_OFF_OFFSET, offset);
            // Note: buffer address would be set here in a full implementation
            sqe.set(ValueLayout.JAVA_INT, SQE_LEN_OFFSET, buffer.remaining());
            return this;
        }

        /**
         * Prepares a write operation.
         *
         * @param fd file descriptor to write to
         * @param buffer buffer to write from
         * @param offset offset in the file
         * @return this SQE
         */
        public SQE prepareWrite(int fd, ByteBuffer buffer, long offset) {
            sqe.set(ValueLayout.JAVA_BYTE, SQE_OPCODE_OFFSET, IoUringNative.IORING_OP_WRITE);
            sqe.set(ValueLayout.JAVA_INT, SQE_FD_OFFSET, fd);
            sqe.set(ValueLayout.JAVA_LONG, SQE_OFF_OFFSET, offset);
            // Note: buffer address would be set here in a full implementation
            sqe.set(ValueLayout.JAVA_INT, SQE_LEN_OFFSET, buffer.remaining());
            return this;
        }

        /**
         * Prepares a poll operation for network I/O.
         *
         * @param fd socket file descriptor
         * @param pollMask events to poll for (POLLIN, POLLOUT, etc.)
         * @return this SQE
         */
        public SQE preparePollAdd(int fd, int pollMask) {
            sqe.set(ValueLayout.JAVA_BYTE, SQE_OPCODE_OFFSET, IoUringNative.IORING_OP_POLL_ADD);
            sqe.set(ValueLayout.JAVA_INT, SQE_FD_OFFSET, fd);
            sqe.set(ValueLayout.JAVA_INT, SQE_LEN_OFFSET, pollMask);
            return this;
        }

        /**
         * Prepares an accept operation for new connections.
         *
         * @param serverFd server socket file descriptor
         * @return this SQE
         */
        public SQE prepareAccept(int serverFd) {
            sqe.set(ValueLayout.JAVA_BYTE, SQE_OPCODE_OFFSET, IoUringNative.IORING_OP_ACCEPT);
            sqe.set(ValueLayout.JAVA_INT, SQE_FD_OFFSET, serverFd);
            return this;
        }

        /**
         * Prepares a send operation.
         *
         * @param fd socket file descriptor
         * @param buffer buffer to send
         * @return this SQE
         */
        public SQE prepareSend(int fd, ByteBuffer buffer) {
            sqe.set(ValueLayout.JAVA_BYTE, SQE_OPCODE_OFFSET, IoUringNative.IORING_OP_SEND);
            sqe.set(ValueLayout.JAVA_INT, SQE_FD_OFFSET, fd);
            // Note: buffer address would be set here in a full implementation
            sqe.set(ValueLayout.JAVA_INT, SQE_LEN_OFFSET, buffer.remaining());
            return this;
        }

        /**
         * Prepares a receive operation.
         *
         * @param fd socket file descriptor
         * @param buffer buffer to receive into
         * @return this SQE
         */
        public SQE prepareRecv(int fd, ByteBuffer buffer) {
            sqe.set(ValueLayout.JAVA_BYTE, SQE_OPCODE_OFFSET, IoUringNative.IORING_OP_RECV);
            sqe.set(ValueLayout.JAVA_INT, SQE_FD_OFFSET, fd);
            // Note: buffer address would be set here in a full implementation
            sqe.set(ValueLayout.JAVA_INT, SQE_LEN_OFFSET, buffer.remaining());
            return this;
        }

        /**
         * Sets user data for this operation.
         * This value will be returned in the completion event.
         *
         * @param userData user data (typically a pointer or ID)
         * @return this SQE
         */
        public SQE setUserData(long userData) {
            sqe.set(ValueLayout.JAVA_LONG, SQE_USER_DATA_OFFSET, userData);
            return this;
        }

        /**
         * Sets the I/O priority for this operation.
         *
         * @param priority priority value
         * @return this SQE
         */
        public SQE setPriority(short priority) {
            sqe.set(ValueLayout.JAVA_SHORT, SQE_IOPRIO_OFFSET, priority);
            return this;
        }

        /**
         * Sets flags for this operation.
         *
         * @param flags operation flags
         * @return this SQE
         */
        public SQE setFlags(byte flags) {
            sqe.set(ValueLayout.JAVA_BYTE, SQE_FLAGS_OFFSET, flags);
            return this;
        }
    }
}
