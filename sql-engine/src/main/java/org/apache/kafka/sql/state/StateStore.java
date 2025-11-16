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

/**
 * Interface for persistent state storage.
 */
public interface StateStore {

    /**
     * Store a state snapshot.
     *
     * @param queryId The query identifier
     * @param snapshot The state snapshot
     */
    void put(String queryId, StateSnapshot snapshot);

    /**
     * Retrieve a state snapshot.
     *
     * @param queryId The query identifier
     * @return The state snapshot, or null if not found
     */
    StateSnapshot get(String queryId);

    /**
     * Delete a state snapshot.
     *
     * @param queryId The query identifier
     */
    void delete(String queryId);

    /**
     * Close the state store.
     */
    void close();
}
