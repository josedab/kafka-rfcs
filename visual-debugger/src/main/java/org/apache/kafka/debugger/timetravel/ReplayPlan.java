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
package org.apache.kafka.debugger.timetravel;

import org.apache.kafka.debugger.capture.CapturedMessage;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Plan for replaying events in time order
 */
public class ReplayPlan {
    private final List<ReplayEvent> events;
    private final long startTime;
    private final long endTime;

    public ReplayPlan(List<CapturedMessage> messages, List<StateSnapshot> snapshots) {
        this.events = new ArrayList<>();

        // Convert messages to replay events
        for (CapturedMessage msg : messages) {
            events.add(new MessageEvent(msg));
        }

        // Add state snapshots
        for (StateSnapshot snapshot : snapshots) {
            events.add(new StateEvent(snapshot));
        }

        // Sort events by timestamp
        events.sort(Comparator.comparingLong(ReplayEvent::getTimestamp));

        // Calculate time range
        if (events.isEmpty()) {
            this.startTime = 0;
            this.endTime = 0;
        } else {
            this.startTime = events.get(0).getTimestamp();
            this.endTime = events.get(events.size() - 1).getTimestamp();
        }
    }

    public List<ReplayEvent> getEvents() {
        return events;
    }

    public long getStartTime() {
        return startTime;
    }

    public long getEndTime() {
        return endTime;
    }

    public int getEventCount() {
        return events.size();
    }

    public long getDuration() {
        return endTime - startTime;
    }
}
