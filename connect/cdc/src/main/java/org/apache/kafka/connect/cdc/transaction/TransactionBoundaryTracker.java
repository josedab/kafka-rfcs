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
package org.apache.kafka.connect.cdc.transaction;

import org.apache.kafka.connect.cdc.ChangeEvent;
import org.apache.kafka.connect.cdc.ChangeEventProducer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks transaction boundaries and ensures all changes in a transaction
 * are published atomically.
 */
public class TransactionBoundaryTracker {
    private final Map<String, TransactionState> activeTransactions;
    private final TransactionBuffer buffer;
    private final ChangeEventProducer producer;
    private final long transactionTimeout;

    public TransactionBoundaryTracker(ChangeEventProducer producer, long transactionTimeout) {
        this.activeTransactions = new ConcurrentHashMap<>();
        this.buffer = new TransactionBuffer();
        this.producer = producer;
        this.transactionTimeout = transactionTimeout;
    }

    /**
     * Handle a transaction event.
     */
    public void handleTransactionEvent(TransactionEvent event) {
        String txId = event.getTransactionId();

        switch (event.getType()) {
            case BEGIN:
                beginTransaction(txId, event.getTimestamp());
                break;

            case DATA_CHANGE:
                addToTransaction(txId, event.getChangeEvent());
                break;

            case COMMIT:
                commitTransaction(txId, event.getCommitTimestamp());
                break;

            case ROLLBACK:
                rollbackTransaction(txId);
                break;
        }
    }

    private void beginTransaction(String txId, long timestamp) {
        TransactionState state = new TransactionState(txId, timestamp);
        activeTransactions.put(txId, state);

        // Schedule timeout if needed
        scheduleTimeout(txId);
    }

    private void addToTransaction(String txId, ChangeEvent change) {
        TransactionState state = activeTransactions.get(txId);
        if (state != null) {
            state.addChange(change);
            buffer.add(txId, change);
        } else {
            // Non-transactional change - publish immediately
            publishChange(change);
        }
    }

    private void commitTransaction(String txId, long commitTimestamp) {
        TransactionState state = activeTransactions.remove(txId);
        if (state != null) {
            // Create transaction envelope
            TransactionEnvelope envelope = new TransactionEnvelope(
                txId,
                state.getBeginTimestamp(),
                commitTimestamp,
                state.getChanges()
            );

            // Publish as atomic unit
            publishTransaction(envelope);

            // Clear buffer
            buffer.clear(txId);
        }
    }

    private void rollbackTransaction(String txId) {
        activeTransactions.remove(txId);
        buffer.clear(txId);
    }

    private void publishTransaction(TransactionEnvelope envelope) {
        // Send all changes in a single Kafka transaction
        producer.beginTransaction();

        try {
            // Send all changes
            for (ChangeEvent change : envelope.getChanges()) {
                change.setTransactionId(envelope.getTransactionId());
                producer.send(change);
            }

            producer.commitTransaction();
        } catch (Exception e) {
            producer.abortTransaction();
            throw new CDCException("Failed to publish transaction", e);
        }
    }

    private void publishChange(ChangeEvent change) {
        producer.send(change);
    }

    private void scheduleTimeout(String txId) {
        // In a real implementation, this would schedule a timeout task
    }

    /**
     * Represents the state of an active transaction.
     */
    private static class TransactionState {
        private final String txId;
        private final long beginTimestamp;
        private final List<ChangeEvent> changes;

        public TransactionState(String txId, long beginTimestamp) {
            this.txId = txId;
            this.beginTimestamp = beginTimestamp;
            this.changes = new ArrayList<>();
        }

        public void addChange(ChangeEvent change) {
            changes.add(change);
        }

        public long getBeginTimestamp() {
            return beginTimestamp;
        }

        public List<ChangeEvent> getChanges() {
            return changes;
        }
    }

    /**
     * Buffer for transaction changes.
     */
    private static class TransactionBuffer {
        private final Map<String, List<ChangeEvent>> buffer = new ConcurrentHashMap<>();

        public void add(String txId, ChangeEvent change) {
            buffer.computeIfAbsent(txId, k -> new ArrayList<>()).add(change);
        }

        public void clear(String txId) {
            buffer.remove(txId);
        }
    }

    private static class CDCException extends RuntimeException {
        public CDCException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
