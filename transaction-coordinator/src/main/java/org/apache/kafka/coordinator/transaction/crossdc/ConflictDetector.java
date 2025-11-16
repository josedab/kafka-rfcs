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
package org.apache.kafka.coordinator.transaction.crossdc;

import org.apache.kafka.coordinator.transaction.crossdc.Conflict.ReadWriteConflict;
import org.apache.kafka.coordinator.transaction.crossdc.Conflict.WriteWriteConflict;
import org.apache.kafka.coordinator.transaction.crossdc.HybridLogicalClock.HybridTimestamp;
import org.apache.kafka.coordinator.transaction.crossdc.RegionalTransaction.Read;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Detects conflicts between concurrent transactions.
 */
public class ConflictDetector {
    private final DependencyGraph dependencyGraph;
    private final Map<String, List<GlobalTransactionId>> keyWriters;

    public ConflictDetector() {
        this.dependencyGraph = new DependencyGraph();
        this.keyWriters = new ConcurrentHashMap<>();
    }

    /**
     * Detect conflicts for a regional transaction.
     *
     * @param rtx The regional transaction to check
     * @return Set of detected conflicts
     */
    public Set<Conflict> detectConflicts(RegionalTransaction rtx) {
        Set<Conflict> conflicts = new HashSet<>();

        // Check write-write conflicts
        for (WriteSet.Write write : rtx.getWriteSet().getWrites()) {
            List<GlobalTransactionId> concurrent = findConcurrentWrites(write.getKey());

            for (GlobalTransactionId concurrentTx : concurrent) {
                if (!canSerialize(rtx.getId(), concurrentTx)) {
                    conflicts.add(new WriteWriteConflict(
                        rtx.getId(),
                        concurrentTx,
                        write.getKey()
                    ));
                }
            }
        }

        // Check read-write conflicts (for strict serializability)
        for (Read read : rtx.getReadSet()) {
            List<GlobalTransactionId> writers = findConcurrentWriters(
                read.getKey(),
                read.getReadTimestamp()
            );

            for (GlobalTransactionId writer : writers) {
                if (createsCycle(rtx.getId(), writer)) {
                    conflicts.add(new ReadWriteConflict(
                        rtx.getId(),
                        writer,
                        read.getKey()
                    ));
                }
            }
        }

        return conflicts;
    }

    /**
     * Find transactions that have concurrent writes to a key.
     */
    private List<GlobalTransactionId> findConcurrentWrites(String key) {
        return keyWriters.getOrDefault(key, new ArrayList<>());
    }

    /**
     * Find transactions that wrote to a key after a given timestamp.
     */
    private List<GlobalTransactionId> findConcurrentWriters(String key, HybridTimestamp timestamp) {
        List<GlobalTransactionId> writers = keyWriters.getOrDefault(key, new ArrayList<>());
        List<GlobalTransactionId> concurrent = new ArrayList<>();

        for (GlobalTransactionId writer : writers) {
            if (writer.getTimestamp().compareTo(timestamp) > 0) {
                concurrent.add(writer);
            }
        }

        return concurrent;
    }

    /**
     * Check if two transactions can be serialized without conflict.
     */
    private boolean canSerialize(GlobalTransactionId tx1, GlobalTransactionId tx2) {
        // Use timestamp ordering for deterministic conflict resolution
        return tx1.getTimestamp().compareTo(tx2.getTimestamp()) < 0;
    }

    /**
     * Check if adding an edge would create a cycle in the dependency graph.
     */
    private boolean createsCycle(GlobalTransactionId from, GlobalTransactionId to) {
        return dependencyGraph.wouldCreateCycle(from, to);
    }

    /**
     * Register a write operation.
     */
    public void registerWrite(String key, GlobalTransactionId txId) {
        keyWriters.computeIfAbsent(key, k -> new ArrayList<>()).add(txId);
    }

    /**
     * Dependency graph for detecting serialization conflicts.
     */
    private static class DependencyGraph {
        private final Map<GlobalTransactionId, Set<GlobalTransactionId>> edges;

        public DependencyGraph() {
            this.edges = new ConcurrentHashMap<>();
        }

        public void addEdge(GlobalTransactionId from, GlobalTransactionId to) {
            edges.computeIfAbsent(from, k -> new HashSet<>()).add(to);
        }

        public boolean wouldCreateCycle(GlobalTransactionId from, GlobalTransactionId to) {
            // Simple cycle detection using DFS
            Set<GlobalTransactionId> visited = new HashSet<>();
            return dfs(to, from, visited);
        }

        private boolean dfs(GlobalTransactionId current, GlobalTransactionId target, Set<GlobalTransactionId> visited) {
            if (current.equals(target)) {
                return true;
            }

            if (visited.contains(current)) {
                return false;
            }

            visited.add(current);
            Set<GlobalTransactionId> neighbors = edges.getOrDefault(current, new HashSet<>());

            for (GlobalTransactionId neighbor : neighbors) {
                if (dfs(neighbor, target, visited)) {
                    return true;
                }
            }

            return false;
        }
    }

    /**
     * Conflict resolution strategies.
     */
    public static class ConflictResolver {

        /**
         * Select the appropriate resolution strategy for a conflict.
         */
        public ResolutionStrategy selectStrategy(Conflict conflict) {
            if (conflict instanceof WriteWriteConflict) {
                // For write-write conflicts, use timestamp ordering
                return new TimestampOrderingStrategy();
            } else if (conflict instanceof ReadWriteConflict) {
                // For read-write conflicts, retry with newer snapshot
                return new SnapshotRefreshStrategy();
            }

            return new AbortStrategy();
        }

        /**
         * Deterministic conflict resolution across regions.
         */
        public GlobalTransactionId selectWinner(Set<GlobalTransactionId> conflicting) {
            // Use hybrid timestamp for deterministic ordering
            return conflicting.stream()
                .min(Comparator.comparing(GlobalTransactionId::getTimestamp))
                .orElseThrow(() -> new IllegalArgumentException("Empty conflict set"));
        }
    }

    /**
     * Base class for conflict resolution strategies.
     */
    public interface ResolutionStrategy {
        String getName();
    }

    /**
     * Timestamp ordering strategy - earlier transaction wins.
     */
    public static class TimestampOrderingStrategy implements ResolutionStrategy {
        @Override
        public String getName() {
            return "timestamp-ordering";
        }
    }

    /**
     * Snapshot refresh strategy - retry with newer snapshot.
     */
    public static class SnapshotRefreshStrategy implements ResolutionStrategy {
        @Override
        public String getName() {
            return "snapshot-refresh";
        }
    }

    /**
     * Abort strategy - abort the transaction.
     */
    public static class AbortStrategy implements ResolutionStrategy {
        @Override
        public String getName() {
            return "abort";
        }
    }
}
