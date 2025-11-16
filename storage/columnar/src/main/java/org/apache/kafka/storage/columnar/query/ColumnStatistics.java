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
package org.apache.kafka.storage.columnar.query;

/**
 * Statistics for a single column
 */
public class ColumnStatistics {
    private final String columnName;
    private final long distinctCount;
    private final long nullCount;
    private final Object minValue;
    private final Object maxValue;

    public ColumnStatistics(String columnName, long distinctCount, long nullCount,
                           Object minValue, Object maxValue) {
        this.columnName = columnName;
        this.distinctCount = distinctCount;
        this.nullCount = nullCount;
        this.minValue = minValue;
        this.maxValue = maxValue;
    }

    /**
     * Estimate selectivity of a predicate
     */
    public double estimateSelectivity(String operator, Object value) {
        switch (operator) {
            case "=":
                return 1.0 / distinctCount;
            case "<":
            case ">":
                // TODO: Use histogram for better estimates
                return 0.3;
            default:
                return 0.5; // Conservative estimate
        }
    }

    public String getColumnName() {
        return columnName;
    }

    public long getDistinctCount() {
        return distinctCount;
    }

    public long getNullCount() {
        return nullCount;
    }

    public Object getMinValue() {
        return minValue;
    }

    public Object getMaxValue() {
        return maxValue;
    }
}
