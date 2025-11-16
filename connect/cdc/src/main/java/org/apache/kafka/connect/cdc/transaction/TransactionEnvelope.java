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

import java.util.List;

/**
 * Envelope containing all changes within a database transaction.
 */
public class TransactionEnvelope {
    private final String transactionId;
    private final long beginTimestamp;
    private final long commitTimestamp;
    private final List<ChangeEvent> changes;

    public TransactionEnvelope(
            String transactionId,
            long beginTimestamp,
            long commitTimestamp,
            List<ChangeEvent> changes) {
        this.transactionId = transactionId;
        this.beginTimestamp = beginTimestamp;
        this.commitTimestamp = commitTimestamp;
        this.changes = changes;
    }

    public String getTransactionId() {
        return transactionId;
    }

    public long getBeginTimestamp() {
        return beginTimestamp;
    }

    public long getCommitTimestamp() {
        return commitTimestamp;
    }

    public List<ChangeEvent> getChanges() {
        return changes;
    }
}
