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
package org.apache.kafka.aiops.rootcause;

import org.apache.kafka.aiops.model.Anomaly;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Directed graph representing causal relationships between anomalies.
 */
public class CausalGraph {
    private final List<Anomaly> nodes;
    private final Map<Anomaly, List<CausalEdge>> edges;

    public CausalGraph() {
        this.nodes = new ArrayList<>();
        this.edges = new HashMap<>();
    }

    public void addNode(Anomaly anomaly) {
        nodes.add(anomaly);
        edges.putIfAbsent(anomaly, new ArrayList<>());
    }

    public void addEdge(Anomaly from, Anomaly to, double strength) {
        edges.get(from).add(new CausalEdge(to, strength));
    }

    public List<Anomaly> getNodes() {
        return nodes;
    }

    public List<CausalEdge> getEdges(Anomaly from) {
        return edges.getOrDefault(from, new ArrayList<>());
    }

    /**
     * Represents a causal edge in the graph.
     */
    public static class CausalEdge {
        private final Anomaly target;
        private final double strength;

        public CausalEdge(Anomaly target, double strength) {
            this.target = target;
            this.strength = strength;
        }

        public Anomaly getTarget() {
            return target;
        }

        public double getStrength() {
            return strength;
        }
    }
}
