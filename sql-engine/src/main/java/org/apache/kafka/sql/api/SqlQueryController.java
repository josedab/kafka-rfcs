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
package org.apache.kafka.sql.api;

import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.kafka.sql.KafkaSqlEngine;
import org.apache.kafka.sql.QueryResult;
import org.apache.kafka.sql.QueryStatus;
import org.apache.kafka.sql.execution.StreamingQuery;

/**
 * REST API controller for SQL query execution.
 * This would typically be integrated with an HTTP server framework.
 */
public class SqlQueryController {
    private final KafkaSqlEngine sqlEngine;

    public SqlQueryController(KafkaSqlEngine sqlEngine) {
        this.sqlEngine = sqlEngine;
    }

    /**
     * Execute a SQL query.
     *
     * @param request The SQL request
     * @return Query result
     */
    public QueryResult executeQuery(SqlRequest request) {
        try {
            StreamingQuery query = sqlEngine.parse(request.getSql());

            if (request.isStreaming()) {
                // Return streaming query ID
                String queryId = sqlEngine.executeStreaming(query);
                return new QueryResult(queryId, "STREAMING");
            } else {
                // Execute bounded query
                int limit = request.getLimit() > 0 ? request.getLimit() : 1000;
                return sqlEngine.executeBounded(query, limit);
            }
        } catch (SqlParseException e) {
            throw new BadRequestException("Invalid SQL: " + e.getMessage(), e);
        }
    }

    /**
     * Get query status.
     *
     * @param queryId The query identifier
     * @return Query status
     */
    public QueryStatus getQueryStatus(String queryId) {
        return sqlEngine.getQueryStatus(queryId);
    }

    /**
     * Stop a running query.
     *
     * @param queryId The query identifier
     */
    public void stopQuery(String queryId) {
        sqlEngine.stopQuery(queryId);
    }

    /**
     * SQL query request.
     */
    public static class SqlRequest {
        private String sql;
        private boolean streaming;
        private int limit;

        public SqlRequest() {
        }

        public SqlRequest(String sql, boolean streaming, int limit) {
            this.sql = sql;
            this.streaming = streaming;
            this.limit = limit;
        }

        public String getSql() {
            return sql;
        }

        public void setSql(String sql) {
            this.sql = sql;
        }

        public boolean isStreaming() {
            return streaming;
        }

        public void setStreaming(boolean streaming) {
            this.streaming = streaming;
        }

        public int getLimit() {
            return limit;
        }

        public void setLimit(int limit) {
            this.limit = limit;
        }
    }

    /**
     * Exception for bad requests.
     */
    public static class BadRequestException extends RuntimeException {
        public BadRequestException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
