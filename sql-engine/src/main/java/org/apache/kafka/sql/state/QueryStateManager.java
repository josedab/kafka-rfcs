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
package org.apache.kafka.sql.state;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages state for streaming SQL queries.
 * Handles checkpointing and restoration of query state.
 */
public class QueryStateManager {
    private final StateStore stateStore;
    private final Map<String, QueryState> activeQueries;

    public QueryStateManager(StateStore stateStore) {
        this.stateStore = stateStore;
        this.activeQueries = new ConcurrentHashMap<>();
    }

    /**
     * Get or create query state.
     *
     * @param queryId The query identifier
     * @return Query state
     */
    public QueryState getQueryState(String queryId) {
        return activeQueries.computeIfAbsent(queryId, id -> {
            // Try to restore from state store
            StateSnapshot snapshot = stateStore.get(id);
            if (snapshot != null) {
                return QueryState.fromSnapshot(snapshot);
            }
            return new QueryState(id);
        });
    }

    /**
     * Checkpoint query state to persistent storage.
     *
     * @param queryId The query identifier
     */
    public void checkpoint(String queryId) {
        QueryState state = activeQueries.get(queryId);
        if (state != null) {
            state.checkpoint(stateStore);
        }
    }

    /**
     * Remove query state.
     *
     * @param queryId The query identifier
     */
    public void removeQueryState(String queryId) {
        activeQueries.remove(queryId);
        stateStore.delete(queryId);
    }

    /**
     * Represents the state of a single query.
     */
    public static class QueryState {
        private final String queryId;
        private final Map<String, WindowState> windows;
        private final Map<String, AggregateState> aggregates;
        private long lastCheckpoint;

        public QueryState(String queryId) {
            this.queryId = queryId;
            this.windows = new ConcurrentHashMap<>();
            this.aggregates = new ConcurrentHashMap<>();
            this.lastCheckpoint = System.currentTimeMillis();
        }

        /**
         * Create QueryState from a snapshot.
         */
        public static QueryState fromSnapshot(StateSnapshot snapshot) {
            QueryState state = new QueryState(snapshot.getQueryId());
            state.windows.putAll(snapshot.getWindows());
            state.aggregates.putAll(snapshot.getAggregates());
            state.lastCheckpoint = snapshot.getTimestamp();
            return state;
        }

        /**
         * Checkpoint this query's state.
         */
        public void checkpoint(StateStore store) {
            StateSnapshot snapshot = new StateSnapshot(
                queryId,
                windows,
                aggregates,
                System.currentTimeMillis()
            );

            store.put(queryId, snapshot);
            lastCheckpoint = snapshot.getTimestamp();
        }

        public String getQueryId() {
            return queryId;
        }

        public Map<String, WindowState> getWindows() {
            return windows;
        }

        public Map<String, AggregateState> getAggregates() {
            return aggregates;
        }

        public long getLastCheckpoint() {
            return lastCheckpoint;
        }
    }

    /**
     * Represents window state.
     */
    public static class WindowState {
        private final long startTime;
        private final long endTime;
        private final Map<String, Object> data;

        public WindowState(long startTime, long endTime) {
            this.startTime = startTime;
            this.endTime = endTime;
            this.data = new ConcurrentHashMap<>();
        }

        public long getStartTime() {
            return startTime;
        }

        public long getEndTime() {
            return endTime;
        }

        public Map<String, Object> getData() {
            return data;
        }
    }

    /**
     * Represents aggregate state.
     */
    public static class AggregateState {
        private final String key;
        private long count;
        private double sum;
        private Object min;
        private Object max;

        public AggregateState(String key) {
            this.key = key;
            this.count = 0;
            this.sum = 0.0;
        }

        public void update(Object value) {
            count++;
            if (value instanceof Number) {
                sum += ((Number) value).doubleValue();

                if (min == null || ((Comparable) value).compareTo(min) < 0) {
                    min = value;
                }
                if (max == null || ((Comparable) value).compareTo(max) > 0) {
                    max = value;
                }
            }
        }

        public long getCount() {
            return count;
        }

        public double getSum() {
            return sum;
        }

        public Object getMin() {
            return min;
        }

        public Object getMax() {
            return max;
        }
    }
}
