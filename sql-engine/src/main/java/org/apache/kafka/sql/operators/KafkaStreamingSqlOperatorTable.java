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

import org.apache.calcite.sql.SqlFunction;
import org.apache.calcite.sql.SqlFunctionCategory;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.OperandTypes;
import org.apache.calcite.sql.type.ReturnTypes;
import org.apache.calcite.sql.validate.SqlNameMatcher;

import java.util.ArrayList;
import java.util.List;

/**
 * Custom SQL operator table for Kafka streaming extensions.
 * Provides windowing functions and Kafka-specific metadata functions.
 */
public class KafkaStreamingSqlOperatorTable implements SqlOperatorTable {

    private static final KafkaStreamingSqlOperatorTable INSTANCE = new KafkaStreamingSqlOperatorTable();

    /**
     * TUMBLE window function for fixed-size time windows.
     * Usage: TUMBLE(timestamp_column, INTERVAL '1' HOUR)
     */
    public static final SqlFunction TUMBLE = new SqlFunction(
        "TUMBLE",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.ARG0,
        null,
        OperandTypes.sequence(
            "'TUMBLE(timestamp, interval)'",
            OperandTypes.DATETIME,
            OperandTypes.INTERVAL
        ),
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * HOP window function for sliding time windows.
     * Usage: HOP(timestamp_column, INTERVAL '5' MINUTE, INTERVAL '1' HOUR)
     */
    public static final SqlFunction HOP = new SqlFunction(
        "HOP",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.ARG0,
        null,
        OperandTypes.sequence(
            "'HOP(timestamp, slide, size)'",
            OperandTypes.DATETIME,
            OperandTypes.INTERVAL,
            OperandTypes.INTERVAL
        ),
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * SESSION window function for session-based windows.
     * Usage: SESSION(timestamp_column, INTERVAL '30' MINUTE)
     */
    public static final SqlFunction SESSION = new SqlFunction(
        "SESSION",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.ARG0,
        null,
        OperandTypes.sequence(
            "'SESSION(timestamp, gap)'",
            OperandTypes.DATETIME,
            OperandTypes.INTERVAL
        ),
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * TUMBLE_START returns the start time of a tumbling window.
     */
    public static final SqlFunction TUMBLE_START = new SqlFunction(
        "TUMBLE_START",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.TIMESTAMP,
        null,
        OperandTypes.sequence(
            "'TUMBLE_START(timestamp, interval)'",
            OperandTypes.DATETIME,
            OperandTypes.INTERVAL
        ),
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * TUMBLE_END returns the end time of a tumbling window.
     */
    public static final SqlFunction TUMBLE_END = new SqlFunction(
        "TUMBLE_END",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.TIMESTAMP,
        null,
        OperandTypes.sequence(
            "'TUMBLE_END(timestamp, interval)'",
            OperandTypes.DATETIME,
            OperandTypes.INTERVAL
        ),
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * KAFKA_TIMESTAMP returns the Kafka record timestamp.
     */
    public static final SqlFunction KAFKA_TIMESTAMP = new SqlFunction(
        "KAFKA_TIMESTAMP",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.TIMESTAMP,
        null,
        OperandTypes.NILADIC,
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * KAFKA_PARTITION returns the Kafka partition number.
     */
    public static final SqlFunction KAFKA_PARTITION = new SqlFunction(
        "KAFKA_PARTITION",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.INTEGER,
        null,
        OperandTypes.NILADIC,
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * KAFKA_OFFSET returns the Kafka record offset.
     */
    public static final SqlFunction KAFKA_OFFSET = new SqlFunction(
        "KAFKA_OFFSET",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.BIGINT,
        null,
        OperandTypes.NILADIC,
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    /**
     * KAFKA_KEY returns the Kafka record key.
     */
    public static final SqlFunction KAFKA_KEY = new SqlFunction(
        "KAFKA_KEY",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.VARCHAR_2000,
        null,
        OperandTypes.NILADIC,
        SqlFunctionCategory.USER_DEFINED_FUNCTION
    );

    private final List<SqlOperator> operatorList;

    private KafkaStreamingSqlOperatorTable() {
        operatorList = new ArrayList<>();
        operatorList.add(TUMBLE);
        operatorList.add(HOP);
        operatorList.add(SESSION);
        operatorList.add(TUMBLE_START);
        operatorList.add(TUMBLE_END);
        operatorList.add(KAFKA_TIMESTAMP);
        operatorList.add(KAFKA_PARTITION);
        operatorList.add(KAFKA_OFFSET);
        operatorList.add(KAFKA_KEY);
    }

    public static KafkaStreamingSqlOperatorTable instance() {
        return INSTANCE;
    }

    @Override
    public void lookupOperatorOverloads(SqlIdentifier opName, SqlFunctionCategory category,
                                       SqlSyntax syntax, List<SqlOperator> operatorList,
                                       SqlNameMatcher nameMatcher) {
        for (SqlOperator operator : this.operatorList) {
            if (nameMatcher.matches(operator.getName(), opName.getSimple())) {
                operatorList.add(operator);
            }
        }
    }

    @Override
    public List<SqlOperator> getOperatorList() {
        return new ArrayList<>(operatorList);
    }
}
