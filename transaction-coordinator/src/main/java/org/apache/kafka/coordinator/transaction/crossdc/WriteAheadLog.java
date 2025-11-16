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

/**
 * Write-ahead log for transaction durability.
 */
public interface WriteAheadLog {

    /**
     * Append a record to the write-ahead log.
     *
     * @param record The record to append
     */
    void append(LogRecord record);

    /**
     * Base class for log records.
     */
    abstract class LogRecord {
        private final GlobalTransactionId transactionId;

        protected LogRecord(GlobalTransactionId transactionId) {
            this.transactionId = transactionId;
        }

        public GlobalTransactionId getTransactionId() {
            return transactionId;
        }
    }

    /**
     * Record indicating a transaction is prepared.
     */
    class PrepareRecord extends LogRecord {
        private final WriteSet writeSet;

        public PrepareRecord(GlobalTransactionId transactionId, WriteSet writeSet) {
            super(transactionId);
            this.writeSet = writeSet;
        }

        public WriteSet getWriteSet() {
            return writeSet;
        }
    }

    /**
     * Record indicating a transaction is committed.
     */
    class CommitRecord extends LogRecord {
        private final HybridTimestamp commitTimestamp;

        public CommitRecord(GlobalTransactionId transactionId, HybridTimestamp commitTimestamp) {
            super(transactionId);
            this.commitTimestamp = commitTimestamp;
        }

        public HybridTimestamp getCommitTimestamp() {
            return commitTimestamp;
        }
    }

    /**
     * Record indicating a transaction is aborted.
     */
    class AbortRecord extends LogRecord {
        public AbortRecord(GlobalTransactionId transactionId) {
            super(transactionId);
        }
    }
}
