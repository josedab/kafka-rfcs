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

/**
 * Represents a transaction-related event.
 */
public class TransactionEvent {
    private final TransactionEventType type;
    private final String transactionId;
    private final long timestamp;
    private final ChangeEvent changeEvent;
    private final Long commitTimestamp;

    public TransactionEvent(
            TransactionEventType type,
            String transactionId,
            long timestamp,
            ChangeEvent changeEvent,
            Long commitTimestamp) {
        this.type = type;
        this.transactionId = transactionId;
        this.timestamp = timestamp;
        this.changeEvent = changeEvent;
        this.commitTimestamp = commitTimestamp;
    }

    public TransactionEventType getType() {
        return type;
    }

    public String getTransactionId() {
        return transactionId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public ChangeEvent getChangeEvent() {
        return changeEvent;
    }

    public Long getCommitTimestamp() {
        return commitTimestamp;
    }

    public enum TransactionEventType {
        BEGIN,
        DATA_CHANGE,
        COMMIT,
        ROLLBACK
    }
}
