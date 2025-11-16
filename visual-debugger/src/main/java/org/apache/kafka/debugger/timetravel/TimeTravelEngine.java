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
import org.apache.kafka.debugger.capture.DebugStorageEngine;
import org.apache.kafka.debugger.state.StateSnapshotManager;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Engine for time-travel debugging and replay
 */
public class TimeTravelEngine {
    private final DebugStorageEngine storage;
    private final StateSnapshotManager stateManager;
    private final ReplayCoordinator replayCoordinator;

    public TimeTravelEngine(DebugStorageEngine storage, StateSnapshotManager stateManager) {
        this.storage = storage;
        this.stateManager = stateManager;
        this.replayCoordinator = new ReplayCoordinator();
    }

    /**
     * Get timeline view of message flow over time
     */
    public TimelineView getTimeline(String topic, TimeRange range) {
        String sql = """
            SELECT
                toStartOfSecond(timestamp) as time_bucket,
                count() as message_count,
                avg(latency_ms) as avg_latency,
                quantile(0.99)(latency_ms) as p99_latency
            FROM debug_messages
            WHERE topic = ?
                AND timestamp BETWEEN ? AND ?
            GROUP BY time_bucket
            ORDER BY time_bucket
        """;

        // Query would be executed here - simplified for implementation
        List<TimePoint> timeline = new ArrayList<>();

        // Add annotations for anomalies
        List<Annotation> annotations = detectAnomalies(timeline);

        return new TimelineView(timeline, annotations);
    }

    /**
     * Create a replay session for time-travel debugging
     */
    public ReplaySession createReplaySession(ReplayRequest request) {
        ReplaySession session = new ReplaySession(UUID.randomUUID().toString());

        // Get messages in time range
        List<CapturedMessage> messages = getMessagesInRange(
            request.getTopic(),
            request.getStartTime(),
            request.getEndTime()
        );

        // Get state snapshots
        List<StateSnapshot> snapshots = stateManager.getSnapshots(
            request.getApplicationId(),
            request.getStartTime()
        );

        // Create replay plan
        ReplayPlan plan = new ReplayPlan(messages, snapshots);
        session.setPlan(plan);

        // Start replay coordinator
        replayCoordinator.startReplay(session, plan);

        return session;
    }

    /**
     * Replay events at specified speed
     */
    public void replayAtSpeed(ReplaySession session, double speed) {
        ReplayPlan plan = session.getPlan();
        long startTime = System.currentTimeMillis();
        long replayStartTime = plan.getStartTime();

        for (ReplayEvent event : plan.getEvents()) {
            long eventOffset = event.getTimestamp() - replayStartTime;
            long targetTime = startTime + (long) (eventOffset / speed);

            // Wait until target time
            while (System.currentTimeMillis() < targetTime) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }

            // Replay event
            replayEvent(session, event);

            // Update UI
            session.notifyProgress(event);
        }
    }

    /**
     * Replay a single event
     */
    private void replayEvent(ReplaySession session, ReplayEvent event) {
        if (event instanceof MessageEvent) {
            MessageEvent msgEvent = (MessageEvent) event;

            // In a real implementation, would send to replay topic
            System.out.println("Replaying message: " + msgEvent.getMessageId() +
                " to topic: " + msgEvent.getTopic());

        } else if (event instanceof StateEvent) {
            StateEvent stateEvent = (StateEvent) event;

            // Restore state
            stateManager.restoreState(
                session.getApplicationId(),
                stateEvent.getStateSnapshot()
            );
        }
    }

    /**
     * Detect anomalies in timeline for annotation
     */
    private List<Annotation> detectAnomalies(List<TimePoint> timeline) {
        List<Annotation> annotations = new ArrayList<>();

        // Simple anomaly detection based on throughput variance
        if (timeline.isEmpty()) return annotations;

        double avgThroughput = timeline.stream()
            .mapToDouble(TimePoint::getMessageCount)
            .average()
            .orElse(0);

        for (int i = 0; i < timeline.size(); i++) {
            TimePoint point = timeline.get(i);
            if (point.getMessageCount() > avgThroughput * 2) {
                annotations.add(new Annotation(
                    point.getTimestamp(),
                    "High throughput spike",
                    AnnotationType.WARNING
                ));
            }
        }

        return annotations;
    }

    /**
     * Get messages in time range
     */
    private List<CapturedMessage> getMessagesInRange(String topic, long startTime, long endTime) {
        // Would query storage - simplified for implementation
        return new ArrayList<>();
    }

    /**
     * Pause replay at specific point
     */
    public void pauseReplay(ReplaySession session) {
        replayCoordinator.pause(session);
    }

    /**
     * Resume replay
     */
    public void resumeReplay(ReplaySession session) {
        replayCoordinator.resume(session);
    }

    /**
     * Seek to specific time in replay
     */
    public void seekTo(ReplaySession session, long timestamp) {
        replayCoordinator.seekTo(session, timestamp);
    }
}
