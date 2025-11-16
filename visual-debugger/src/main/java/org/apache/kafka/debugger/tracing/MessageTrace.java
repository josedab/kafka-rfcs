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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Represents a complete message trace through the system
 */
public class MessageTrace {
    private final String messageId;
    private final List<TraceSpan> spans;
    private final Map<String, Object> context;
    private final List<LineageNode> upstreamNodes;
    private final List<LineageNode> downstreamNodes;
    private TraceMetrics metrics;

    private static final long SLA_THRESHOLD_MS = 1000;

    public MessageTrace(String messageId) {
        this.messageId = messageId;
        this.spans = new ArrayList<>();
        this.context = new HashMap<>();
        this.upstreamNodes = new ArrayList<>();
        this.downstreamNodes = new ArrayList<>();
    }

    public void addSpan(TraceSpan span) {
        spans.add(span);

        // Calculate span metrics
        span.setDuration(span.getEndTime() - span.getStartTime());

        // Detect issues
        if (span.getDuration() > SLA_THRESHOLD_MS) {
            span.addWarning("Exceeded SLA threshold");
        }

        if (span.hasError()) {
            context.put("error", true);
            context.put("errorMessage", span.getError());
        }
    }

    public void addUpstreamNode(LineageNode node) {
        upstreamNodes.add(node);
    }

    public void addDownstreamNode(LineageNode node) {
        downstreamNodes.add(node);
    }

    public String getMessageId() {
        return messageId;
    }

    public List<TraceSpan> getSpans() {
        return spans;
    }

    public Map<String, Object> getContext() {
        return context;
    }

    public List<LineageNode> getUpstreamNodes() {
        return upstreamNodes;
    }

    public List<LineageNode> getDownstreamNodes() {
        return downstreamNodes;
    }

    public TraceMetrics getMetrics() {
        return metrics;
    }

    public void setMetrics(TraceMetrics metrics) {
        this.metrics = metrics;
    }

    /**
     * Check if trace has any errors
     */
    public boolean hasErrors() {
        return Boolean.TRUE.equals(context.get("error"));
    }

    /**
     * Get total trace duration
     */
    public long getTotalDuration() {
        if (spans.isEmpty()) {
            return 0;
        }
        long start = spans.get(0).getStartTime();
        long end = spans.get(spans.size() - 1).getEndTime();
        return end - start;
    }
}
