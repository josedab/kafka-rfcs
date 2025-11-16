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
package org.apache.kafka.coordinator.transaction.crossdc;

import java.util.Set;

/**
 * Represents a global transaction spanning multiple datacenters.
 */
public class GlobalTransaction {
    private final GlobalTransactionId id;
    private final Set<Region> participatingRegions;
    private volatile CrossDCTransactionState state;

    public GlobalTransaction(
        GlobalTransactionId id,
        Set<Region> participatingRegions,
        CrossDCTransactionState state
    ) {
        this.id = id;
        this.participatingRegions = participatingRegions;
        this.state = state;
    }

    public GlobalTransactionId getId() {
        return id;
    }

    public Set<Region> getParticipatingRegions() {
        return participatingRegions;
    }

    public CrossDCTransactionState getState() {
        return state;
    }

    public void setState(CrossDCTransactionState state) {
        this.state = state;
    }

    @Override
    public String toString() {
        return "GlobalTransaction{" +
               "id=" + id +
               ", participatingRegions=" + participatingRegions +
               ", state=" + state +
               '}';
    }
}
