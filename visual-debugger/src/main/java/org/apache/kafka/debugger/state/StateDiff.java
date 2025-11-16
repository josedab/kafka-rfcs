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

import java.util.ArrayList;
import java.util.List;

/**
 * Represents differences between two state snapshots
 */
public class StateDiff {
    private final List<DiffEntry> additions;
    private final List<DiffEntry> deletions;
    private final List<DiffEntry> modifications;

    public StateDiff() {
        this.additions = new ArrayList<>();
        this.deletions = new ArrayList<>();
        this.modifications = new ArrayList<>();
    }

    public void addAddition(String key, Object value) {
        additions.add(new DiffEntry(key, null, value));
    }

    public void addDeletion(String key, Object oldValue) {
        deletions.add(new DiffEntry(key, oldValue, null));
    }

    public void addModification(String key, Object oldValue, Object newValue) {
        modifications.add(new DiffEntry(key, oldValue, newValue));
    }

    public List<DiffEntry> getAdditions() {
        return additions;
    }

    public List<DiffEntry> getDeletions() {
        return deletions;
    }

    public List<DiffEntry> getModifications() {
        return modifications;
    }

    public int getTotalChanges() {
        return additions.size() + deletions.size() + modifications.size();
    }

    public static class DiffEntry {
        private final String key;
        private final Object oldValue;
        private final Object newValue;

        public DiffEntry(String key, Object oldValue, Object newValue) {
            this.key = key;
            this.oldValue = oldValue;
            this.newValue = newValue;
        }

        public String getKey() {
            return key;
        }

        public Object getOldValue() {
            return oldValue;
        }

        public Object getNewValue() {
            return newValue;
        }
    }
}
