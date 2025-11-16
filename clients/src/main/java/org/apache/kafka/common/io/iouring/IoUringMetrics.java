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

import java.util.concurrent.atomic.AtomicLong;

/**
 * Metrics for io_uring operations.
 *
 * This class tracks various metrics related to io_uring usage,
 * including syscall counts, operation counts, and queue utilization.
 */
public class IoUringMetrics {

    // Syscall metrics
    private final AtomicLong setupCalls = new AtomicLong(0);
    private final AtomicLong enterCalls = new AtomicLong(0);
    private final AtomicLong registerCalls = new AtomicLong(0);

    // Operation metrics
    private final AtomicLong operationsSubmitted = new AtomicLong(0);
    private final AtomicLong operationsCompleted = new AtomicLong(0);
    private final AtomicLong operationsFailed = new AtomicLong(0);

    // Operation type breakdowns
    private final AtomicLong readOps = new AtomicLong(0);
    private final AtomicLong writeOps = new AtomicLong(0);
    private final AtomicLong pollOps = new AtomicLong(0);
    private final AtomicLong sendOps = new AtomicLong(0);
    private final AtomicLong recvOps = new AtomicLong(0);

    // Batching metrics
    private final AtomicLong totalBatches = new AtomicLong(0);
    private final AtomicLong totalBatchSize = new AtomicLong(0);

    // Queue metrics
    private final AtomicLong sqFullEvents = new AtomicLong(0);
    private final AtomicLong cqOverflowEvents = new AtomicLong(0);

    /**
     * Records a setup syscall.
     */
    public void recordSetup() {
        setupCalls.incrementAndGet();
    }

    /**
     * Records an enter syscall.
     */
    public void recordEnter() {
        enterCalls.incrementAndGet();
    }

    /**
     * Records a register syscall.
     */
    public void recordRegister() {
        registerCalls.incrementAndGet();
    }

    /**
     * Records operations submitted.
     *
     * @param count number of operations
     */
    public void recordSubmit(int count) {
        operationsSubmitted.addAndGet(count);
        totalBatches.incrementAndGet();
        totalBatchSize.addAndGet(count);
    }

    /**
     * Records an operation completion.
     *
     * @param success whether the operation succeeded
     */
    public void recordCompletion(boolean success) {
        operationsCompleted.incrementAndGet();
        if (!success) {
            operationsFailed.incrementAndGet();
        }
    }

    /**
     * Records an operation by type.
     *
     * @param opcode io_uring operation code
     */
    public void recordOperation(byte opcode) {
        switch (opcode) {
            case IoUringNative.IORING_OP_READ:
                readOps.incrementAndGet();
                break;
            case IoUringNative.IORING_OP_WRITE:
                writeOps.incrementAndGet();
                break;
            case IoUringNative.IORING_OP_POLL_ADD:
                pollOps.incrementAndGet();
                break;
            case IoUringNative.IORING_OP_SEND:
                sendOps.incrementAndGet();
                break;
            case IoUringNative.IORING_OP_RECV:
                recvOps.incrementAndGet();
                break;
        }
    }

    /**
     * Records a submission queue full event.
     */
    public void recordSQFull() {
        sqFullEvents.incrementAndGet();
    }

    /**
     * Records a completion queue overflow event.
     */
    public void recordCQOverflow() {
        cqOverflowEvents.incrementAndGet();
    }

    // Getters for metrics

    public long getSetupCalls() {
        return setupCalls.get();
    }

    public long getEnterCalls() {
        return enterCalls.get();
    }

    public long getRegisterCalls() {
        return registerCalls.get();
    }

    public long getTotalSyscalls() {
        return setupCalls.get() + enterCalls.get() + registerCalls.get();
    }

    public long getOperationsSubmitted() {
        return operationsSubmitted.get();
    }

    public long getOperationsCompleted() {
        return operationsCompleted.get();
    }

    public long getOperationsFailed() {
        return operationsFailed.get();
    }

    public long getReadOps() {
        return readOps.get();
    }

    public long getWriteOps() {
        return writeOps.get();
    }

    public long getPollOps() {
        return pollOps.get();
    }

    public long getSendOps() {
        return sendOps.get();
    }

    public long getRecvOps() {
        return recvOps.get();
    }

    public long getTotalBatches() {
        return totalBatches.get();
    }

    public double getAverageBatchSize() {
        long batches = totalBatches.get();
        return batches > 0 ? (double) totalBatchSize.get() / batches : 0.0;
    }

    public long getSQFullEvents() {
        return sqFullEvents.get();
    }

    public long getCQOverflowEvents() {
        return cqOverflowEvents.get();
    }

    /**
     * Resets all metrics to zero.
     */
    public void reset() {
        setupCalls.set(0);
        enterCalls.set(0);
        registerCalls.set(0);
        operationsSubmitted.set(0);
        operationsCompleted.set(0);
        operationsFailed.set(0);
        readOps.set(0);
        writeOps.set(0);
        pollOps.set(0);
        sendOps.set(0);
        recvOps.set(0);
        totalBatches.set(0);
        totalBatchSize.set(0);
        sqFullEvents.set(0);
        cqOverflowEvents.set(0);
    }

    @Override
    public String toString() {
        return String.format(
                "IoUringMetrics{syscalls=%d, submitted=%d, completed=%d, failed=%d, " +
                "avgBatchSize=%.2f, reads=%d, writes=%d, polls=%d, sends=%d, recvs=%d}",
                getTotalSyscalls(),
                getOperationsSubmitted(),
                getOperationsCompleted(),
                getOperationsFailed(),
                getAverageBatchSize(),
                getReadOps(),
                getWriteOps(),
                getPollOps(),
                getSendOps(),
                getRecvOps()
        );
    }
}
