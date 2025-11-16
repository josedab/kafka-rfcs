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
package org.apache.kafka.storage.columnar.flight;

import org.apache.kafka.common.TopicPartition;

/**
 * Query request for Arrow Flight
 */
public class QueryRequest {
    private final String sql;
    private final TopicPartition partition;

    public QueryRequest(String sql, TopicPartition partition) {
        this.sql = sql;
        this.partition = partition;
    }

    public String getSql() {
        return sql;
    }

    public TopicPartition getPartition() {
        return partition;
    }
}
