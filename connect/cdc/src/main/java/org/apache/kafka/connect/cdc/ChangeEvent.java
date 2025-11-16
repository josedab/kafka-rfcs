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
package org.apache.kafka.connect.cdc;

import java.util.Map;

/**
 * Represents a change event captured from a database.
 */
public class ChangeEvent {
    private final ChangeType operation;
    private final String database;
    private final String table;
    private final Map<String, Object> before;
    private final Map<String, Object> after;
    private final long timestamp;
    private final String position;

    private String transactionId;
    private Integer transactionEventNumber;

    public ChangeEvent(
            ChangeType operation,
            String database,
            String table,
            Map<String, Object> before,
            Map<String, Object> after,
            long timestamp,
            String position) {
        this.operation = operation;
        this.database = database;
        this.table = table;
        this.before = before;
        this.after = after;
        this.timestamp = timestamp;
        this.position = position;
    }

    public ChangeType getOperation() {
        return operation;
    }

    public String getDatabase() {
        return database;
    }

    public String getTableName() {
        return table;
    }

    public Map<String, Object> getBefore() {
        return before;
    }

    public Map<String, Object> getAfter() {
        return after;
    }

    public void setAfter(Map<String, Object> after) {
        // Used by filters to modify the event
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getPosition() {
        return position;
    }

    public String getTransactionId() {
        return transactionId;
    }

    public void setTransactionId(String transactionId) {
        this.transactionId = transactionId;
    }

    public Integer getTransactionEventNumber() {
        return transactionEventNumber;
    }

    public void setTransactionEventNumber(Integer transactionEventNumber) {
        this.transactionEventNumber = transactionEventNumber;
    }

    public Object getKey() {
        // Extract primary key from after (or before for DELETE)
        Map<String, Object> data = after != null ? after : before;
        return data != null ? data.get("id") : null;
    }
}
