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
package org.apache.kafka.sql.execution;

import org.apache.calcite.rel.RelNode;

/**
 * Represents a parsed and optimized streaming SQL query.
 */
public class StreamingQuery {
    private final String id;
    private final String sql;
    private final RelNode optimizedPlan;

    public StreamingQuery(String id, String sql, RelNode optimizedPlan) {
        this.id = id;
        this.sql = sql;
        this.optimizedPlan = optimizedPlan;
    }

    public String getId() {
        return id;
    }

    public String getSql() {
        return sql;
    }

    public RelNode getOptimizedPlan() {
        return optimizedPlan;
    }

    @Override
    public String toString() {
        return "StreamingQuery{" +
               "id='" + id + '\'' +
               ", sql='" + sql + '\'' +
               '}';
    }
}
