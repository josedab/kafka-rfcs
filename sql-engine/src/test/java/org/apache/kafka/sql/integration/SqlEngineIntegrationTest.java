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
package org.apache.kafka.sql.integration;

import org.apache.kafka.sql.KafkaSqlEngine;
import org.apache.kafka.sql.QueryStatus;
import org.apache.kafka.sql.execution.StreamingQuery;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for SQL Engine with example queries.
 * These tests demonstrate the SQL capabilities described in RFC-0005.
 */
public class SqlEngineIntegrationTest {

    private KafkaSqlEngine sqlEngine;

    @BeforeEach
    public void setUp() {
        sqlEngine = new KafkaSqlEngine();
    }

    @AfterEach
    public void tearDown() {
        if (sqlEngine != null) {
            sqlEngine.close();
        }
    }

    @Test
    public void testSimpleFilteringAndProjection() throws Exception {
        // Example from RFC: Simple filtering and projection
        String sql = "SELECT user_id, amount, timestamp " +
                    "FROM purchases " +
                    "WHERE amount > 100.0";

        StreamingQuery query = sqlEngine.parse(sql);
        assertNotNull(query);
        assertNotNull(query.getOptimizedPlan());
    }

    @Test
    public void testWindowedAggregation() throws Exception {
        // Example from RFC: Windowed aggregation
        String sql = "SELECT " +
                    "  user_id, " +
                    "  COUNT(*) as purchase_count, " +
                    "  SUM(amount) as total_amount " +
                    "FROM purchases " +
                    "GROUP BY user_id";

        StreamingQuery query = sqlEngine.parse(sql);
        assertNotNull(query);
    }

    @Test
    public void testComplexQuery() throws Exception {
        // Complex query with multiple operations
        String sql = "SELECT " +
                    "  user_id, " +
                    "  product_id, " +
                    "  SUM(amount) as total " +
                    "FROM purchases " +
                    "WHERE amount > 50 " +
                    "GROUP BY user_id, product_id";

        StreamingQuery query = sqlEngine.parse(sql);
        assertNotNull(query);
        assertNotNull(query.getId());
        assertNotNull(query.getOptimizedPlan());
    }

    @Test
    public void testMultipleQueries() throws Exception {
        // Test that we can parse multiple queries
        String sql1 = "SELECT * FROM purchases WHERE amount > 100";
        String sql2 = "SELECT user_id, COUNT(*) FROM orders GROUP BY user_id";

        StreamingQuery query1 = sqlEngine.parse(sql1);
        StreamingQuery query2 = sqlEngine.parse(sql2);

        assertNotNull(query1);
        assertNotNull(query2);
        assertNotEquals(query1.getId(), query2.getId());
    }

    @Test
    public void testQueryLifecycle() throws Exception {
        // Test full query lifecycle
        String sql = "SELECT * FROM purchases";

        // Parse query
        StreamingQuery query = sqlEngine.parse(sql);
        assertNotNull(query);

        // Execute streaming query
        String queryId = sqlEngine.executeStreaming(query);
        assertNotNull(queryId);

        // Check status
        QueryStatus status = sqlEngine.getQueryStatus(queryId);
        assertNotNull(status);

        // Stop query
        sqlEngine.stopQuery(queryId);

        // Verify stopped
        QueryStatus stoppedStatus = sqlEngine.getQueryStatus(queryId);
        assertEquals(QueryStatus.State.STOPPED, stoppedStatus.getState());
    }
}
