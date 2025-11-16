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
package org.apache.kafka.debugger.state;

import org.apache.kafka.debugger.timetravel.StateSnapshot;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages state snapshots for time-travel debugging
 */
public class StateSnapshotManager {
    private final Map<String, List<StateSnapshot>> snapshots;
    private final long snapshotIntervalMs;

    public StateSnapshotManager() {
        this(60000); // Default: 1 minute interval
    }

    public StateSnapshotManager(long snapshotIntervalMs) {
        this.snapshots = new ConcurrentHashMap<>();
        this.snapshotIntervalMs = snapshotIntervalMs;
    }

    /**
     * Get snapshot at specific timestamp
     */
    public StateSnapshot getSnapshot(String applicationId, String stateStoreName, long timestamp) {
        String key = getKey(applicationId, stateStoreName);
        List<StateSnapshot> snapshotList = snapshots.get(key);

        if (snapshotList == null || snapshotList.isEmpty()) {
            return null;
        }

        // Binary search for exact timestamp
        for (StateSnapshot snapshot : snapshotList) {
            if (snapshot.getTimestamp() == timestamp) {
                return snapshot;
            }
        }

        return null;
    }

    /**
     * Get nearest snapshot before or at the given timestamp
     */
    public StateSnapshot getNearestSnapshot(String applicationId, String stateStoreName, long timestamp) {
        String key = getKey(applicationId, stateStoreName);
        List<StateSnapshot> snapshotList = snapshots.get(key);

        if (snapshotList == null || snapshotList.isEmpty()) {
            return null;
        }

        StateSnapshot nearest = null;
        for (StateSnapshot snapshot : snapshotList) {
            if (snapshot.getTimestamp() <= timestamp) {
                if (nearest == null || snapshot.getTimestamp() > nearest.getTimestamp()) {
                    nearest = snapshot;
                }
            }
        }

        return nearest;
    }

    /**
     * Get all snapshots for an application within time range
     */
    public List<StateSnapshot> getSnapshots(String applicationId, long startTime) {
        List<StateSnapshot> result = new ArrayList<>();

        for (Map.Entry<String, List<StateSnapshot>> entry : snapshots.entrySet()) {
            if (entry.getKey().startsWith(applicationId)) {
                for (StateSnapshot snapshot : entry.getValue()) {
                    if (snapshot.getTimestamp() >= startTime) {
                        result.add(snapshot);
                    }
                }
            }
        }

        result.sort(Comparator.comparingLong(StateSnapshot::getTimestamp));
        return result;
    }

    /**
     * Save a snapshot
     */
    public void saveSnapshot(StateSnapshot snapshot) {
        String key = getKey(snapshot.getApplicationId(), snapshot.getStateStoreName());
        snapshots.computeIfAbsent(key, k -> new ArrayList<>()).add(snapshot);

        // Keep snapshots sorted by timestamp
        snapshots.get(key).sort(Comparator.comparingLong(StateSnapshot::getTimestamp));
    }

    /**
     * Restore state from snapshot
     */
    public void restoreState(String applicationId, StateSnapshot snapshot) {
        // In a real implementation, this would restore the state to the Kafka Streams state store
        System.out.println("Restoring state for application: " + applicationId +
            " from snapshot at timestamp: " + snapshot.getTimestamp());
    }

    /**
     * Clean up old snapshots
     */
    public void cleanupSnapshots(long retentionMs) {
        long cutoffTime = System.currentTimeMillis() - retentionMs;

        for (List<StateSnapshot> snapshotList : snapshots.values()) {
            snapshotList.removeIf(snapshot -> snapshot.getTimestamp() < cutoffTime);
        }
    }

    private String getKey(String applicationId, String stateStoreName) {
        return applicationId + ":" + stateStoreName;
    }
}
