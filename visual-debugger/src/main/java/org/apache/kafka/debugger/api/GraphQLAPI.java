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
package org.apache.kafka.debugger.api;

import org.apache.kafka.debugger.capture.DebugStorageEngine;
import org.apache.kafka.debugger.interactive.Breakpoint;
import org.apache.kafka.debugger.interactive.InteractiveDebugger;
import org.apache.kafka.debugger.state.StateInspector;
import org.apache.kafka.debugger.state.StateSnapshotManager;
import org.apache.kafka.debugger.state.StateView;
import org.apache.kafka.debugger.timetravel.ReplayRequest;
import org.apache.kafka.debugger.timetravel.ReplaySession;
import org.apache.kafka.debugger.timetravel.TimeTravelEngine;
import org.apache.kafka.debugger.tracing.MessageTrace;
import org.apache.kafka.debugger.tracing.MessageTracer;

import java.util.HashMap;
import java.util.Map;

/**
 * GraphQL API implementation for visual debugger
 */
public class GraphQLAPI {
    private final TimeTravelEngine timeTravelEngine;
    private final MessageTracer messageTracer;
    private final StateInspector stateInspector;
    private final InteractiveDebugger debugger;
    private final DebugStorageEngine storage;

    public GraphQLAPI(Map<String, Object> config) {
        this.storage = new DebugStorageEngine(config);
        StateSnapshotManager snapshotManager = new StateSnapshotManager();
        this.timeTravelEngine = new TimeTravelEngine(storage, snapshotManager);
        this.messageTracer = new MessageTracer(storage);
        this.stateInspector = new StateInspector(snapshotManager);
        this.debugger = new InteractiveDebugger();
    }

    // Query resolvers

    public Object getTopology(String applicationId) {
        // Would return topology from Kafka Streams
        Map<String, Object> topology = new HashMap<>();
        topology.put("applicationId", applicationId);
        topology.put("nodes", new Object[0]);
        topology.put("edges", new Object[0]);
        return topology;
    }

    public Object getTimeline(String topic, long startTime, long endTime) {
        return timeTravelEngine.getTimeline(
            topic,
            new org.apache.kafka.debugger.timetravel.TimelineView.TimeRange(startTime, endTime)
        );
    }

    public ReplaySession getReplaySession(String sessionId) {
        // Would look up session from coordinator
        return null;
    }

    public MessageTrace traceMessage(String messageId) {
        return messageTracer.traceMessage(messageId);
    }

    public StateView inspectState(String applicationId, String stateStore, long timestamp) {
        return stateInspector.inspectState(applicationId, stateStore, timestamp);
    }

    // Mutation resolvers

    public ReplaySession createReplaySession(ReplayRequest request) {
        return timeTravelEngine.createReplaySession(request);
    }

    public Map<String, Object> controlReplay(String sessionId, String command) {
        Map<String, Object> status = new HashMap<>();
        status.put("sessionId", sessionId);
        status.put("state", "RUNNING");
        status.put("progress", 0.5);
        return status;
    }

    public Breakpoint setBreakpoint(Map<String, Object> breakpointInput) {
        // Create and set breakpoint
        return null;
    }

    public boolean removeBreakpoint(String breakpointId) {
        debugger.removeBreakpoint(breakpointId);
        return true;
    }

    public String exportTrace(String messageId, String format) {
        MessageTrace trace = messageTracer.traceMessage(messageId);
        // Would serialize to requested format
        return "{}";
    }
}
