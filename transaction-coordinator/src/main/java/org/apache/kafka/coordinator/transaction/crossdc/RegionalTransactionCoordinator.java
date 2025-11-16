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
package org.apache.kafka.coordinator.transaction.crossdc;

import org.apache.kafka.coordinator.transaction.crossdc.HybridLogicalClock.HybridTimestamp;
import org.apache.kafka.coordinator.transaction.crossdc.RegionalTransaction.Read;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Regional transaction coordinator that manages transactions within a specific datacenter.
 * Works in coordination with the global coordinator for cross-DC transactions.
 */
public class RegionalTransactionCoordinator {
    private final Region region;
    private final Map<GlobalTransactionId, RegionalTransaction> transactions;
    private final ConflictDetector conflictDetector;
    private final WriteAheadLog wal;
    private final LockManager lockManager;
    private final VersionStore versionStore;

    public RegionalTransactionCoordinator(
        Region region,
        ConflictDetector conflictDetector,
        WriteAheadLog wal
    ) {
        this.region = region;
        this.conflictDetector = conflictDetector;
        this.wal = wal;
        this.transactions = new ConcurrentHashMap<>();
        this.lockManager = new LockManager();
        this.versionStore = new VersionStore();
    }

    /**
     * Begin a regional transaction as part of a global transaction.
     *
     * @param gtx The global transaction
     */
    public void beginTransaction(GlobalTransaction gtx) {
        RegionalTransaction rtx = new RegionalTransaction(gtx.getId(), region);
        transactions.put(gtx.getId(), rtx);
    }

    /**
     * Prepare the regional transaction for commit.
     *
     * @param gtxId The global transaction ID
     * @return Result indicating if the region can commit
     */
    public RegionPrepareResult prepare(GlobalTransactionId gtxId) {
        RegionalTransaction rtx = transactions.get(gtxId);

        if (rtx == null) {
            return RegionPrepareResult.failure("Transaction not found");
        }

        // Check for conflicts
        Set<Conflict> conflicts = conflictDetector.detectConflicts(rtx);

        if (!conflicts.isEmpty()) {
            return RegionPrepareResult.failure("Conflicts detected", conflicts);
        }

        // Prepare transaction (acquire locks, validate)
        try {
            // Acquire write locks
            for (WriteSet.Write write : rtx.getWriteSet().getWrites()) {
                if (!lockManager.acquireLock(write.getKey(), gtxId, LockType.WRITE)) {
                    rollbackPrepare(rtx);
                    return RegionPrepareResult.failure("Failed to acquire lock for key: " + write.getKey());
                }
            }

            // Validate read set
            for (Read read : rtx.getReadSet()) {
                if (!validate(read)) {
                    rollbackPrepare(rtx);
                    return RegionPrepareResult.failure("Read validation failed for key: " + read.getKey());
                }
            }

            // Write prepare record to WAL
            wal.append(new WriteAheadLog.PrepareRecord(gtxId, rtx.getWriteSet()));

            // Mark as prepared
            rtx.setState(CrossDCTransactionState.PREPARED);

            return RegionPrepareResult.success(rtx.getWriteSet());

        } catch (Exception e) {
            // Rollback on any error
            rollbackPrepare(rtx);
            return RegionPrepareResult.failure("Prepare failed: " + e.getMessage());
        }
    }

    /**
     * Commit the regional transaction.
     *
     * @param gtxId The global transaction ID
     * @param commitTimestamp The global commit timestamp
     */
    public void commit(GlobalTransactionId gtxId, HybridTimestamp commitTimestamp) {
        RegionalTransaction rtx = transactions.get(gtxId);
        if (rtx == null) {
            return;
        }

        // Apply writes with commit timestamp
        for (WriteSet.Write write : rtx.getWriteSet().getWrites()) {
            versionStore.applyWrite(write, commitTimestamp);
        }

        // Write commit record
        wal.append(new WriteAheadLog.CommitRecord(gtxId, commitTimestamp));

        // Release locks
        releaseLocks(rtx);

        // Clean up
        transactions.remove(gtxId);
    }

    /**
     * Abort the regional transaction.
     *
     * @param gtxId The global transaction ID
     */
    public void abort(GlobalTransactionId gtxId) {
        RegionalTransaction rtx = transactions.get(gtxId);
        if (rtx == null) {
            return;
        }

        // Write abort record
        wal.append(new WriteAheadLog.AbortRecord(gtxId));

        // Release locks
        releaseLocks(rtx);

        // Clean up
        transactions.remove(gtxId);
    }

    /**
     * Validate that a read is still consistent.
     */
    private boolean validate(Read read) {
        Version latestVersion = versionStore.getLatestVersion(read.getKey());

        // Check if read version is still current
        return latestVersion != null &&
               latestVersion.getTimestamp().equals(read.getReadTimestamp());
    }

    /**
     * Rollback the prepare phase.
     */
    private void rollbackPrepare(RegionalTransaction rtx) {
        releaseLocks(rtx);
    }

    /**
     * Release all locks held by the transaction.
     */
    private void releaseLocks(RegionalTransaction rtx) {
        for (WriteSet.Write write : rtx.getWriteSet().getWrites()) {
            lockManager.releaseLock(write.getKey(), rtx.getId());
        }
    }

    /**
     * Lock types for concurrency control.
     */
    public enum LockType {
        READ,
        WRITE
    }

    /**
     * Simple lock manager for transaction concurrency control.
     */
    private static class LockManager {
        private final Map<String, GlobalTransactionId> locks = new ConcurrentHashMap<>();

        public synchronized boolean acquireLock(String key, GlobalTransactionId txId, LockType type) {
            GlobalTransactionId holder = locks.get(key);
            if (holder == null || holder.equals(txId)) {
                locks.put(key, txId);
                return true;
            }
            return false;
        }

        public synchronized void releaseLock(String key, GlobalTransactionId txId) {
            locks.remove(key, txId);
        }
    }

    /**
     * Versioned data store for MVCC.
     */
    private static class VersionStore {
        private final Map<String, Version> versions = new ConcurrentHashMap<>();

        public void applyWrite(WriteSet.Write write, HybridTimestamp timestamp) {
            versions.put(write.getKey(), new Version(write.getValue(), timestamp));
        }

        public Version getLatestVersion(String key) {
            return versions.get(key);
        }
    }

    /**
     * A versioned value in the store.
     */
    private static class Version {
        private final byte[] value;
        private final HybridTimestamp timestamp;

        public Version(byte[] value, HybridTimestamp timestamp) {
            this.value = value;
            this.timestamp = timestamp;
        }

        public byte[] getValue() {
            return value;
        }

        public HybridTimestamp getTimestamp() {
            return timestamp;
        }
    }
}
