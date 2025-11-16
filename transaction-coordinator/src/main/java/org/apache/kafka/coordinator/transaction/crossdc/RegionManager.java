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

import org.apache.kafka.coordinator.transaction.crossdc.HybridLogicalClock.HybridTimestamp;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages regional transaction coordinators.
 */
public class RegionManager {
    private final Map<Region, RegionalTransactionCoordinator> regionalCoordinators;

    public RegionManager() {
        this.regionalCoordinators = new ConcurrentHashMap<>();
    }

    public void registerRegion(Region region, RegionalTransactionCoordinator coordinator) {
        regionalCoordinators.put(region, coordinator);
    }

    public void notifyTransactionBegin(Region region, GlobalTransaction gtx) {
        RegionalTransactionCoordinator coordinator = regionalCoordinators.get(region);
        if (coordinator != null) {
            coordinator.beginTransaction(gtx);
        }
    }

    public RegionPrepareResult prepare(Region region, GlobalTransactionId gtxId) {
        RegionalTransactionCoordinator coordinator = regionalCoordinators.get(region);
        if (coordinator != null) {
            return coordinator.prepare(gtxId);
        }
        return RegionPrepareResult.failure("Region not found: " + region);
    }

    public void commit(Region region, GlobalTransactionId gtxId, HybridTimestamp commitTimestamp) {
        RegionalTransactionCoordinator coordinator = regionalCoordinators.get(region);
        if (coordinator != null) {
            coordinator.commit(gtxId, commitTimestamp);
        }
    }

    public void abort(Region region, GlobalTransactionId gtxId) {
        RegionalTransactionCoordinator coordinator = regionalCoordinators.get(region);
        if (coordinator != null) {
            coordinator.abort(gtxId);
        }
    }
}
