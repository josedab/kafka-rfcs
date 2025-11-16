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

import org.apache.kafka.sql.execution.StreamingQuery;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.AfterEach;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for KafkaSqlEngine.
 */
public class KafkaSqlEngineTest {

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
    public void testEngineInitialization() {
        assertNotNull(sqlEngine);
    }

    @Test
    public void testSimpleSelectParsing() throws Exception {
        String sql = "SELECT * FROM purchases";
        StreamingQuery query = sqlEngine.parse(sql);

        assertNotNull(query);
        assertNotNull(query.getId());
        assertEquals(sql, query.getSql());
    }

    @Test
    public void testSelectWithFilter() throws Exception {
        String sql = "SELECT user_id, amount FROM purchases WHERE amount > 100";
        StreamingQuery query = sqlEngine.parse(sql);

        assertNotNull(query);
        assertNotNull(query.getOptimizedPlan());
    }

    @Test
    public void testAggregationQuery() throws Exception {
        String sql = "SELECT user_id, COUNT(*), SUM(amount) FROM purchases GROUP BY user_id";
        StreamingQuery query = sqlEngine.parse(sql);

        assertNotNull(query);
        assertNotNull(query.getOptimizedPlan());
    }

    @Test
    public void testInvalidSqlThrowsException() {
        String invalidSql = "INVALID SQL SYNTAX";

        assertThrows(Exception.class, () -> {
            sqlEngine.parse(invalidSql);
        });
    }

    @Test
    public void testQueryStatusNotFound() {
        String nonExistentQueryId = "non-existent-query";
        QueryStatus status = sqlEngine.getQueryStatus(nonExistentQueryId);

        assertNotNull(status);
        assertEquals(QueryStatus.State.NOT_FOUND, status.getState());
    }

    @Test
    public void testStopNonExistentQuery() {
        // Should not throw exception
        assertDoesNotThrow(() -> {
            sqlEngine.stopQuery("non-existent-query");
        });
    }
}
