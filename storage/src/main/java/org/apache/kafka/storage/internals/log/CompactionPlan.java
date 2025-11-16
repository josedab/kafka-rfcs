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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A plan for compacting log segments.
 * Contains one or more compaction tasks that can be executed in parallel.
 */
public class CompactionPlan {
    private final List<CompactionTask> tasks;

    public CompactionPlan() {
        this.tasks = new ArrayList<>();
    }

    /**
     * Add a task to the compaction plan.
     *
     * @param task The task to add
     */
    public void addTask(CompactionTask task) {
        tasks.add(task);
    }

    /**
     * Get all tasks in this plan.
     *
     * @return Unmodifiable list of tasks
     */
    public List<CompactionTask> getTasks() {
        return Collections.unmodifiableList(tasks);
    }

    /**
     * Check if this plan has any tasks.
     *
     * @return true if there are tasks to execute
     */
    public boolean hasTasks() {
        return !tasks.isEmpty();
    }

    /**
     * Get the number of tasks in this plan.
     *
     * @return The number of tasks
     */
    public int size() {
        return tasks.size();
    }

    @Override
    public String toString() {
        return "CompactionPlan{tasks=" + tasks.size() + "}";
    }
}
