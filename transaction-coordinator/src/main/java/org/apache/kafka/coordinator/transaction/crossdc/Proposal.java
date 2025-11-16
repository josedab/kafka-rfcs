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

/**
 * Base class for Paxos proposals.
 */
public abstract class Proposal {

    /**
     * Proposal to begin a transaction.
     */
    public static class BeginTransactionProposal extends Proposal {
        private final GlobalTransaction transaction;

        public BeginTransactionProposal(GlobalTransaction transaction) {
            this.transaction = transaction;
        }

        public GlobalTransaction getTransaction() {
            return transaction;
        }

        @Override
        public String toString() {
            return "BeginTransactionProposal{transaction=" + transaction + "}";
        }
    }

    /**
     * Proposal to commit a transaction.
     */
    public static class CommitTransactionProposal extends Proposal {
        private final GlobalTransactionId transactionId;
        private final WriteSet writeSet;

        public CommitTransactionProposal(GlobalTransactionId transactionId, WriteSet writeSet) {
            this.transactionId = transactionId;
            this.writeSet = writeSet;
        }

        public GlobalTransactionId getTransactionId() {
            return transactionId;
        }

        public WriteSet getWriteSet() {
            return writeSet;
        }

        @Override
        public String toString() {
            return "CommitTransactionProposal{transactionId=" + transactionId + ", writeSet=" + writeSet + "}";
        }
    }

    /**
     * Proposal to abort a transaction.
     */
    public static class AbortTransactionProposal extends Proposal {
        private final GlobalTransactionId transactionId;

        public AbortTransactionProposal(GlobalTransactionId transactionId) {
            this.transactionId = transactionId;
        }

        public GlobalTransactionId getTransactionId() {
            return transactionId;
        }

        @Override
        public String toString() {
            return "AbortTransactionProposal{transactionId=" + transactionId + "}";
        }
    }
}
