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
package org.apache.kafka.storage.columnar.engine;

import org.apache.kafka.common.TopicPartition;

import java.util.Set;

/**
 * Request for fetching records from storage
 */
public class FetchRequest {
    private final TopicPartition partition;
    private final long offset;
    private final int maxBytes;
    private final Set<String> columns;
    private final String predicate;

    public FetchRequest(TopicPartition partition, long offset, int maxBytes) {
        this(partition, offset, maxBytes, null, null);
    }

    public FetchRequest(TopicPartition partition, long offset, int maxBytes,
                       Set<String> columns, String predicate) {
        this.partition = partition;
        this.offset = offset;
        this.maxBytes = maxBytes;
        this.columns = columns;
        this.predicate = predicate;
    }

    /**
     * Determine if this is an analytical query based on column projections
     * and predicates
     */
    public boolean isAnalytical() {
        return columns != null || predicate != null;
    }

    public TopicPartition getPartition() {
        return partition;
    }

    public long getOffset() {
        return offset;
    }

    public int getMaxBytes() {
        return maxBytes;
    }

    public Set<String> getColumns() {
        return columns;
    }

    public String getPredicate() {
        return predicate;
    }
}
