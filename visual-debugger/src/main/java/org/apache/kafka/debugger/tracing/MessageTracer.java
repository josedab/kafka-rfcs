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
package org.apache.kafka.debugger.tracing;

import org.apache.kafka.debugger.capture.DebugStorageEngine;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Tracer for message lineage and data flow
 */
public class MessageTracer {
    private final DebugStorageEngine storage;
    private static final long SLA_THRESHOLD_MS = 1000; // 1 second

    public MessageTracer(DebugStorageEngine storage) {
        this.storage = storage;
    }

    /**
     * Trace a message through the entire system
     */
    public MessageTrace traceMessage(String messageId) {
        MessageTrace trace = new MessageTrace(messageId);

        // Build lineage graph
        buildLineageGraph(messageId, trace);

        // Add transformations
        addTransformations(trace);

        // Calculate metrics
        calculateTraceMetrics(trace);

        return trace;
    }

    /**
     * Build lineage graph showing upstream and downstream message flow
     */
    private void buildLineageGraph(String messageId, MessageTrace trace) {
        // Query upstream lineage (parent messages)
        List<LineageNode> upstream = queryUpstreamLineage(messageId);

        // Query downstream lineage (derived messages)
        List<LineageNode> downstream = queryDownstreamLineage(messageId);

        // Build graph
        for (LineageNode node : upstream) {
            trace.addUpstreamNode(node);
        }

        for (LineageNode node : downstream) {
            trace.addDownstreamNode(node);
        }
    }

    /**
     * Query upstream lineage recursively
     */
    private List<LineageNode> queryUpstreamLineage(String messageId) {
        List<LineageNode> result = new ArrayList<>();

        // SQL query would be executed here
        String sql = """
            WITH RECURSIVE lineage AS (
                SELECT
                    message_id,
                    parent_id,
                    topic,
                    timestamp,
                    1 as level
                FROM debug_messages
                WHERE message_id = ?

                UNION ALL

                SELECT
                    m.message_id,
                    m.parent_id,
                    m.topic,
                    m.timestamp,
                    l.level + 1
                FROM debug_messages m
                JOIN lineage l ON m.message_id = l.parent_id
                WHERE l.level < 10
            )
            SELECT * FROM lineage
            ORDER BY level, timestamp
        """;

        // Simulated result - in real implementation would query database
        return result;
    }

    /**
     * Query downstream lineage recursively
     */
    private List<LineageNode> queryDownstreamLineage(String messageId) {
        List<LineageNode> result = new ArrayList<>();

        String sql = """
            WITH RECURSIVE lineage AS (
                SELECT
                    message_id,
                    parent_id,
                    topic,
                    timestamp,
                    1 as level
                FROM debug_messages
                WHERE parent_id = ?

                UNION ALL

                SELECT
                    m.message_id,
                    m.parent_id,
                    m.topic,
                    m.timestamp,
                    l.level + 1
                FROM debug_messages m
                JOIN lineage l ON m.parent_id = l.message_id
                WHERE l.level < 10
            )
            SELECT * FROM lineage
            ORDER BY level, timestamp
        """;

        // Simulated result
        return result;
    }

    /**
     * Add transformation information to trace
     */
    private void addTransformations(MessageTrace trace) {
        // Analyze transformations between messages
        // Would examine processing logic, filters, aggregations, etc.
    }

    /**
     * Calculate metrics for the trace
     */
    private void calculateTraceMetrics(MessageTrace trace) {
        List<TraceSpan> spans = trace.getSpans();

        if (spans.isEmpty()) {
            return;
        }

        long totalDuration = 0;
        long maxDuration = 0;
        int errorCount = 0;

        for (TraceSpan span : spans) {
            totalDuration += span.getDuration();
            maxDuration = Math.max(maxDuration, span.getDuration());

            if (span.hasError()) {
                errorCount++;
            }
        }

        TraceMetrics metrics = new TraceMetrics(
            spans.size(),
            totalDuration,
            totalDuration / spans.size(),
            maxDuration,
            errorCount
        );

        trace.setMetrics(metrics);
    }

    /**
     * Visualize trace as waterfall chart and flow diagram
     */
    public TraceVisualization visualizeTrace(MessageTrace trace) {
        WaterfallChart waterfall = new WaterfallChart();

        for (TraceSpan span : trace.getSpans()) {
            waterfall.addBar(
                span.getOperationName(),
                span.getStartTime(),
                span.getDuration(),
                span.hasError() ? "red" : "green"
            );
        }

        FlowDiagram flow = new FlowDiagram();

        List<TraceSpan> spans = trace.getSpans();
        for (int i = 0; i < spans.size() - 1; i++) {
            TraceSpan current = spans.get(i);
            TraceSpan next = spans.get(i + 1);

            flow.addConnection(
                current.getNodeId(),
                next.getNodeId(),
                next.getStartTime() - current.getEndTime()
            );
        }

        return new TraceVisualization(waterfall, flow);
    }
}
