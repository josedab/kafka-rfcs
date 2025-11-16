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

import java.util.ArrayList;
import java.util.List;

/**
 * Interactive view of state at a point in time
 */
public class StateView {
    private final List<StateEntry> entries;
    private StateStatistics statistics;
    private StateSnapshot snapshot;

    public StateView() {
        this.entries = new ArrayList<>();
    }

    public void addEntry(StateEntry entry) {
        this.entries.add(entry);
    }

    public List<StateEntry> getEntries() {
        return entries;
    }

    public StateStatistics getStatistics() {
        return statistics;
    }

    public void setStatistics(StateStatistics statistics) {
        this.statistics = statistics;
    }

    public StateSnapshot getSnapshot() {
        return snapshot;
    }

    public void setSnapshot(StateSnapshot snapshot) {
        this.snapshot = snapshot;
    }
}
