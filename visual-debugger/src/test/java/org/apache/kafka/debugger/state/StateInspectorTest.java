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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class StateInspectorTest {

    private StateInspector inspector;
    private StateSnapshotManager snapshotManager;

    @BeforeEach
    void setUp() {
        snapshotManager = new StateSnapshotManager();
        inspector = new StateInspector(snapshotManager);
    }

    @Test
    void testInspectState() {
        // Create and save a snapshot
        Map<String, Object> state = new HashMap<>();
        state.put("key1", "value1");
        state.put("key2", 42);

        StateSnapshot snapshot = new StateSnapshot(
            "test-app",
            "test-store",
            1000L,
            state
        );

        snapshotManager.saveSnapshot(snapshot);

        // Inspect the state
        StateView view = inspector.inspectState("test-app", "test-store", 1000L);

        assertNotNull(view);
        assertEquals(2, view.getEntries().size());
        assertNotNull(view.getStatistics());
    }

    @Test
    void testCompareStates() {
        // Create first snapshot
        Map<String, Object> state1 = new HashMap<>();
        state1.put("key1", "value1");
        state1.put("key2", 42);

        StateSnapshot snapshot1 = new StateSnapshot(
            "test-app",
            "test-store",
            1000L,
            state1
        );

        snapshotManager.saveSnapshot(snapshot1);

        // Create second snapshot with changes
        Map<String, Object> state2 = new HashMap<>();
        state2.put("key1", "value1-updated");
        state2.put("key3", "new-value");

        StateSnapshot snapshot2 = new StateSnapshot(
            "test-app",
            "test-store",
            2000L,
            state2
        );

        snapshotManager.saveSnapshot(snapshot2);

        // Compare states
        StateDiff diff = inspector.compareStates("test-app", "test-store", 1000L, 2000L);

        assertNotNull(diff);
        assertEquals(1, diff.getAdditions().size());  // key3 added
        assertEquals(1, diff.getDeletions().size());  // key2 deleted
        assertEquals(1, diff.getModifications().size());  // key1 modified
    }
}
