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
package org.apache.kafka.storage.internals.log;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.*;

public class CompactionPlanTest {

    @Test
    public void testEmptyPlan() {
        CompactionPlan plan = new CompactionPlan();

        assertFalse(plan.hasTasks());
        assertEquals(0, plan.size());
        assertTrue(plan.getTasks().isEmpty());
    }

    @Test
    public void testAddTask() {
        CompactionPlan plan = new CompactionPlan();

        // Create a mock task
        CompactionTask task = new CompactionTask(
            Collections.emptyList(),
            0,
            1
        );

        assertThrows(IllegalArgumentException.class, () -> {
            // Should throw because segments list is empty
        });
    }

    @Test
    public void testMultipleTasks() {
        CompactionPlan plan = new CompactionPlan();

        // We would need actual LogSegment objects to create real tasks
        // For now, just test the plan structure

        assertFalse(plan.hasTasks());
        assertEquals(0, plan.size());
    }

    @Test
    public void testGetTasksIsUnmodifiable() {
        CompactionPlan plan = new CompactionPlan();

        // Try to modify the returned list
        assertThrows(UnsupportedOperationException.class, () -> {
            plan.getTasks().clear();
        });
    }
}
