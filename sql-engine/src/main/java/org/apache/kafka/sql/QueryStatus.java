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
package org.apache.kafka.sql;

/**
 * Represents the status of a SQL query.
 */
public class QueryStatus {

    public enum State {
        RUNNING,
        COMPLETED,
        FAILED,
        STOPPED,
        NOT_FOUND
    }

    private final String queryId;
    private final State state;
    private final long recordsProcessed;
    private final String errorMessage;

    public QueryStatus(String queryId, State state) {
        this(queryId, state, 0, null);
    }

    public QueryStatus(String queryId, State state, long recordsProcessed, String errorMessage) {
        this.queryId = queryId;
        this.state = state;
        this.recordsProcessed = recordsProcessed;
        this.errorMessage = errorMessage;
    }

    public String getQueryId() {
        return queryId;
    }

    public State getState() {
        return state;
    }

    public long getRecordsProcessed() {
        return recordsProcessed;
    }

    public String getErrorMessage() {
        return errorMessage;
    }
}
