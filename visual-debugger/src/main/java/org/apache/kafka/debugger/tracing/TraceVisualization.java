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
import java.util.List;

/**
 * Visualization of a trace
 */
public class TraceVisualization {
    private final WaterfallChart waterfall;
    private final FlowDiagram flow;

    public TraceVisualization(WaterfallChart waterfall, FlowDiagram flow) {
        this.waterfall = waterfall;
        this.flow = flow;
    }

    public WaterfallChart getWaterfall() {
        return waterfall;
    }

    public FlowDiagram getFlow() {
        return flow;
    }
}

class WaterfallChart {
    private final List<WaterfallBar> bars;

    public WaterfallChart() {
        this.bars = new ArrayList<>();
    }

    public void addBar(String operation, long startTime, long duration, String color) {
        bars.add(new WaterfallBar(operation, startTime, duration, color));
    }

    public List<WaterfallBar> getBars() {
        return bars;
    }

    static class WaterfallBar {
        private final String operation;
        private final long startTime;
        private final long duration;
        private final String color;

        public WaterfallBar(String operation, long startTime, long duration, String color) {
            this.operation = operation;
            this.startTime = startTime;
            this.duration = duration;
            this.color = color;
        }

        public String getOperation() {
            return operation;
        }

        public long getStartTime() {
            return startTime;
        }

        public long getDuration() {
            return duration;
        }

        public String getColor() {
            return color;
        }
    }
}

class FlowDiagram {
    private final List<FlowConnection> connections;

    public FlowDiagram() {
        this.connections = new ArrayList<>();
    }

    public void addConnection(String fromNode, String toNode, long latency) {
        connections.add(new FlowConnection(fromNode, toNode, latency));
    }

    public List<FlowConnection> getConnections() {
        return connections;
    }

    static class FlowConnection {
        private final String fromNode;
        private final String toNode;
        private final long latency;

        public FlowConnection(String fromNode, String toNode, long latency) {
            this.fromNode = fromNode;
            this.toNode = toNode;
            this.latency = latency;
        }

        public String getFromNode() {
            return fromNode;
        }

        public String getToNode() {
            return toNode;
        }

        public long getLatency() {
            return latency;
        }
    }
}
