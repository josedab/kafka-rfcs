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

/**
 * Inspector for viewing and analyzing state stores at any point in time
 */
public class StateInspector {
    private final StateSnapshotManager snapshotManager;

    public StateInspector(StateSnapshotManager snapshotManager) {
        this.snapshotManager = snapshotManager;
    }

    /**
     * Inspect state at a specific timestamp
     */
    public StateView inspectState(String applicationId, String stateStoreName, long timestamp) {
        // Get state snapshot at timestamp
        StateSnapshot snapshot = snapshotManager.getSnapshot(
            applicationId,
            stateStoreName,
            timestamp
        );

        if (snapshot == null) {
            // Reconstruct state by replaying changelog
            snapshot = reconstructState(applicationId, stateStoreName, timestamp);
        }

        // Create interactive view
        return createStateView(snapshot);
    }

    /**
     * Reconstruct state by replaying changelog from base snapshot
     */
    private StateSnapshot reconstructState(String applicationId, String stateStoreName, long timestamp) {
        // Get base snapshot before timestamp
        StateSnapshot base = snapshotManager.getNearestSnapshot(
            applicationId,
            stateStoreName,
            timestamp
        );

        // Get changelog entries
        List<ChangelogEntry> changelog = getChangelog(
            applicationId,
            stateStoreName,
            base != null ? base.getTimestamp() : 0,
            timestamp
        );

        // Apply changes to reconstruct state
        Map<String, Object> state = new HashMap<>();
        if (base != null) {
            state.putAll(base.getState());
        }

        for (ChangelogEntry entry : changelog) {
            if (entry.getOperation() == Operation.PUT) {
                state.put(entry.getKey(), entry.getValue());
            } else if (entry.getOperation() == Operation.DELETE) {
                state.remove(entry.getKey());
            }
        }

        return new StateSnapshot(
            applicationId,
            stateStoreName,
            timestamp,
            state
        );
    }

    /**
     * Create an interactive state view
     */
    private StateView createStateView(StateSnapshot snapshot) {
        StateView view = new StateView();

        // Add state entries
        for (Map.Entry<String, Object> entry : snapshot.getState().entrySet()) {
            StateEntry stateEntry = new StateEntry(
                entry.getKey(),
                entry.getValue(),
                getValueType(entry.getValue()),
                calculateSize(entry.getValue())
            );

            // Add history if available
            stateEntry.setHistory(getValueHistory(snapshot, entry.getKey()));

            view.addEntry(stateEntry);
        }

        // Add statistics
        view.setStatistics(new StateStatistics(
            snapshot.getState().size(),
            calculateTotalSize(snapshot),
            getHotKeys(snapshot),
            getAccessPatterns(snapshot)
        ));

        view.setSnapshot(snapshot);

        return view;
    }

    /**
     * Compare states at different times
     */
    public StateDiff compareStates(String applicationId,
                                   String stateStoreName,
                                   long timestamp1,
                                   long timestamp2) {
        StateSnapshot snapshot1 = inspectState(applicationId, stateStoreName, timestamp1).getSnapshot();
        StateSnapshot snapshot2 = inspectState(applicationId, stateStoreName, timestamp2).getSnapshot();

        StateDiff diff = new StateDiff();

        // Find added keys
        for (String key : snapshot2.getState().keySet()) {
            if (!snapshot1.getState().containsKey(key)) {
                diff.addAddition(key, snapshot2.getState().get(key));
            }
        }

        // Find removed keys
        for (String key : snapshot1.getState().keySet()) {
            if (!snapshot2.getState().containsKey(key)) {
                diff.addDeletion(key, snapshot1.getState().get(key));
            }
        }

        // Find modified values
        for (String key : snapshot1.getState().keySet()) {
            if (snapshot2.getState().containsKey(key)) {
                Object value1 = snapshot1.getState().get(key);
                Object value2 = snapshot2.getState().get(key);

                if (!Objects.equals(value1, value2)) {
                    diff.addModification(key, value1, value2);
                }
            }
        }

        return diff;
    }

    /**
     * Get changelog entries for state store
     */
    private List<ChangelogEntry> getChangelog(String applicationId, String stateStoreName,
                                               long startTime, long endTime) {
        // Would query changelog topic - simplified for implementation
        return new ArrayList<>();
    }

    /**
     * Get value history for a specific key
     */
    private List<ValueHistory> getValueHistory(StateSnapshot snapshot, String key) {
        // Would query historical values - simplified
        return new ArrayList<>();
    }

    /**
     * Get the type of a value
     */
    private String getValueType(Object value) {
        if (value == null) return "null";
        return value.getClass().getSimpleName();
    }

    /**
     * Calculate size of a value in bytes
     */
    private long calculateSize(Object value) {
        // Simplified size calculation
        if (value == null) return 0;
        return value.toString().length();
    }

    /**
     * Calculate total size of state
     */
    private long calculateTotalSize(StateSnapshot snapshot) {
        long total = 0;
        for (Object value : snapshot.getState().values()) {
            total += calculateSize(value);
        }
        return total;
    }

    /**
     * Get hot keys (most frequently accessed)
     */
    private List<String> getHotKeys(StateSnapshot snapshot) {
        // Would analyze access patterns - simplified
        return new ArrayList<>();
    }

    /**
     * Get access patterns
     */
    private Map<String, Integer> getAccessPatterns(StateSnapshot snapshot) {
        // Would track access patterns - simplified
        return new HashMap<>();
    }
}

enum Operation {
    PUT,
    DELETE
}

class ChangelogEntry {
    private final String key;
    private final Object value;
    private final Operation operation;
    private final long timestamp;

    public ChangelogEntry(String key, Object value, Operation operation, long timestamp) {
        this.key = key;
        this.value = value;
        this.operation = operation;
        this.timestamp = timestamp;
    }

    public String getKey() {
        return key;
    }

    public Object getValue() {
        return value;
    }

    public Operation getOperation() {
        return operation;
    }

    public long getTimestamp() {
        return timestamp;
    }
}

class ValueHistory {
    private final long timestamp;
    private final Object value;

    public ValueHistory(long timestamp, Object value) {
        this.timestamp = timestamp;
        this.value = value;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public Object getValue() {
        return value;
    }
}
