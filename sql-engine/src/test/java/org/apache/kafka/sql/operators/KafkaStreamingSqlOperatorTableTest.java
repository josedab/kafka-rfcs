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
package org.apache.kafka.sql.operators;

import org.apache.calcite.sql.SqlOperator;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for KafkaStreamingSqlOperatorTable.
 */
public class KafkaStreamingSqlOperatorTableTest {

    @Test
    public void testInstanceSingleton() {
        KafkaStreamingSqlOperatorTable table1 = KafkaStreamingSqlOperatorTable.instance();
        KafkaStreamingSqlOperatorTable table2 = KafkaStreamingSqlOperatorTable.instance();

        assertSame(table1, table2);
    }

    @Test
    public void testOperatorListNotEmpty() {
        KafkaStreamingSqlOperatorTable table = KafkaStreamingSqlOperatorTable.instance();
        List<SqlOperator> operators = table.getOperatorList();

        assertNotNull(operators);
        assertFalse(operators.isEmpty());
    }

    @Test
    public void testContainsWindowFunctions() {
        KafkaStreamingSqlOperatorTable table = KafkaStreamingSqlOperatorTable.instance();
        List<SqlOperator> operators = table.getOperatorList();

        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.TUMBLE));
        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.HOP));
        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.SESSION));
    }

    @Test
    public void testContainsKafkaMetadataFunctions() {
        KafkaStreamingSqlOperatorTable table = KafkaStreamingSqlOperatorTable.instance();
        List<SqlOperator> operators = table.getOperatorList();

        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.KAFKA_TIMESTAMP));
        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.KAFKA_PARTITION));
        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.KAFKA_OFFSET));
        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.KAFKA_KEY));
    }

    @Test
    public void testWindowStartEndFunctions() {
        KafkaStreamingSqlOperatorTable table = KafkaStreamingSqlOperatorTable.instance();
        List<SqlOperator> operators = table.getOperatorList();

        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.TUMBLE_START));
        assertTrue(operators.contains(KafkaStreamingSqlOperatorTable.TUMBLE_END));
    }
}
