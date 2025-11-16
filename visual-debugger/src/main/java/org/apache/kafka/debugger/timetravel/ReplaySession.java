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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

/**
 * Represents an active replay session
 */
public class ReplaySession {
    private final String sessionId;
    private ReplayPlan plan;
    private String applicationId;
    private ReplayState state;
    private long currentTimestamp;
    private final List<Consumer<ReplayEvent>> progressListeners;

    public enum ReplayState {
        CREATED,
        RUNNING,
        PAUSED,
        COMPLETED,
        FAILED
    }

    public ReplaySession(String sessionId) {
        this.sessionId = sessionId;
        this.state = ReplayState.CREATED;
        this.progressListeners = new ArrayList<>();
    }

    public String getSessionId() {
        return sessionId;
    }

    public ReplayPlan getPlan() {
        return plan;
    }

    public void setPlan(ReplayPlan plan) {
        this.plan = plan;
    }

    public String getApplicationId() {
        return applicationId;
    }

    public void setApplicationId(String applicationId) {
        this.applicationId = applicationId;
    }

    public ReplayState getState() {
        return state;
    }

    public void setState(ReplayState state) {
        this.state = state;
    }

    public long getCurrentTimestamp() {
        return currentTimestamp;
    }

    public void setCurrentTimestamp(long currentTimestamp) {
        this.currentTimestamp = currentTimestamp;
    }

    /**
     * Get replay topic name for a given source topic
     */
    public String getReplayTopic(String sourceTopic) {
        return "replay-" + sessionId + "-" + sourceTopic;
    }

    /**
     * Notify progress listeners
     */
    public void notifyProgress(ReplayEvent event) {
        this.currentTimestamp = event.getTimestamp();
        for (Consumer<ReplayEvent> listener : progressListeners) {
            listener.accept(event);
        }
    }

    /**
     * Add progress listener
     */
    public void addProgressListener(Consumer<ReplayEvent> listener) {
        this.progressListeners.add(listener);
    }

    /**
     * Calculate replay progress percentage
     */
    public double getProgress() {
        if (plan == null || plan.getEvents().isEmpty()) {
            return 0.0;
        }

        long startTime = plan.getStartTime();
        long endTime = plan.getEndTime();
        long duration = endTime - startTime;

        if (duration == 0) {
            return 100.0;
        }

        double progress = ((double) (currentTimestamp - startTime) / duration) * 100.0;
        return Math.min(100.0, Math.max(0.0, progress));
    }
}
