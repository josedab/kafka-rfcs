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

import java.util.List;

/**
 * Represents the result of a SQL query execution.
 */
public class QueryResult {
    private final String queryId;
    private final String status;
    private final List<Row> rows;

    public QueryResult(String queryId, String status) {
        this.queryId = queryId;
        this.status = status;
        this.rows = null;
    }

    public QueryResult(List<Row> rows) {
        this.queryId = null;
        this.status = "COMPLETED";
        this.rows = rows;
    }

    public String getQueryId() {
        return queryId;
    }

    public String getStatus() {
        return status;
    }

    public List<Row> getRows() {
        return rows;
    }

    /**
     * Represents a single row in the result set.
     */
    public static class Row {
        private final List<Object> values;

        public Row(List<Object> values) {
            this.values = values;
        }

        public List<Object> getValues() {
            return values;
        }

        public Object get(int index) {
            return values.get(index);
        }

        public int size() {
            return values.size();
        }
    }
}
