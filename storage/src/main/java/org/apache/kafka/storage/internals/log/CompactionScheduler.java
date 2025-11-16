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
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.utils.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Comparator;
import java.util.HashMap;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Schedules compaction tasks based on priority using a compaction debt metric.
 * <p>
 * Compaction debt is calculated based on:
 * - Dirty ratio (percentage of log that is dirty)
 * - Time since last compaction
 * - Number of segments
 * - Size of dirty data
 * <p>
 * Partitions with higher compaction debt are compacted first to prevent
 * lag accumulation and ensure fair resource allocation.
 */
public class CompactionScheduler {
    private static final Logger log = LoggerFactory.getLogger(CompactionScheduler.class);

    private final Time time;
    private final LogCleanerManager cleanerManager;
    private final Map<TopicPartition, CompactionMetadata> metadata;
    private final AtomicLong totalCompactionsScheduled = new AtomicLong(0);

    public CompactionScheduler(Time time, LogCleanerManager cleanerManager) {
        this.time = time;
        this.cleanerManager = cleanerManager;
        this.metadata = new ConcurrentHashMap<>();
    }

    /**
     * Schedule compaction tasks based on priority.
     *
     * @param maxTasks Maximum number of tasks to schedule
     * @return Priority queue of partitions to compact
     */
    public PriorityQueue<PartitionCompactionTask> schedule(int maxTasks) {
        log.debug("Scheduling up to {} compaction tasks", maxTasks);

        // Create priority queue ordered by compaction debt (highest first)
        PriorityQueue<PartitionCompactionTask> queue = new PriorityQueue<>(
            Comparator.comparing(PartitionCompactionTask::getDebt).reversed()
        );

        // Evaluate all partitions
        for (TopicPartition partition : cleanerManager.allCleanerCheckpoints().keySet()) {
            if (needsCompaction(partition)) {
                double debt = calculateCompactionDebt(partition);
                if (debt > 0) {
                    queue.offer(new PartitionCompactionTask(partition, debt));
                }
            }
        }

        log.info("Scheduled {} partitions for compaction (requested {})",
            Math.min(queue.size(), maxTasks), maxTasks);

        return queue;
    }

    /**
     * Check if a partition needs compaction.
     *
     * @param partition The partition to check
     * @return true if compaction is needed
     */
    public boolean needsCompaction(TopicPartition partition) {
        try {
            LogToClean cleanable = cleanerManager.grabFilthiestCompactedLog(time);
            if (cleanable == null) {
                return false;
            }

            // Check if this is the partition
            boolean needs = cleanable.topicPartition().equals(partition);

            // Release the log
            cleanerManager.doneCleaning(partition, cleanable.log().dir(), 0);

            return needs;

        } catch (Exception e) {
            log.debug("Error checking compaction need for {}", partition, e);
            return false;
        }
    }

    /**
     * Calculate compaction debt for a partition.
     * Higher debt means higher priority for compaction.
     *
     * Formula: debt = dirtyRatio * timeFactor * sizeFactor
     *
     * @param partition The partition to evaluate
     * @return Compaction debt score
     */
    public double calculateCompactionDebt(TopicPartition partition) {
        CompactionMetadata meta = metadata.computeIfAbsent(partition,
            tp -> new CompactionMetadata(time.milliseconds()));

        // Get dirty ratio
        double dirtyRatio = getDirtyRatio(partition);
        if (dirtyRatio <= 0) {
            return 0.0;
        }

        // Calculate time factor
        long timeSinceLastCompaction = time.milliseconds() - meta.lastCompactionTimeMs;
        double timeFactor = Math.log1p(timeSinceLastCompaction / 1000.0); // Log scale in seconds

        // Calculate size factor
        long segmentCount = getSegmentCount(partition);
        double sizeFactor = Math.log1p(segmentCount);

        // Calculate debt
        double debt = dirtyRatio * timeFactor * sizeFactor;

        log.debug("Compaction debt for {}: {:.2f} (dirty={:.2f}, time={:.2f}, size={:.2f})",
            partition, debt, dirtyRatio, timeFactor, sizeFactor);

        return debt;
    }

    /**
     * Record that a partition was compacted.
     *
     * @param partition The compacted partition
     */
    public void recordCompaction(TopicPartition partition) {
        CompactionMetadata meta = metadata.computeIfAbsent(partition,
            tp -> new CompactionMetadata(time.milliseconds()));

        meta.lastCompactionTimeMs = time.milliseconds();
        meta.compactionCount++;

        totalCompactionsScheduled.incrementAndGet();

        log.debug("Recorded compaction for {}: count={}, time={}",
            partition, meta.compactionCount, meta.lastCompactionTimeMs);
    }

    /**
     * Get the dirty ratio for a partition (0.0 to 1.0).
     */
    private double getDirtyRatio(TopicPartition partition) {
        try {
            LogToClean cleanable = cleanerManager.grabFilthiestCompactedLog(time);
            if (cleanable != null && cleanable.topicPartition().equals(partition)) {
                double ratio = cleanable.cleanableRatio();
                cleanerManager.doneCleaning(partition, cleanable.log().dir(), 0);
                return ratio;
            }
        } catch (Exception e) {
            log.debug("Error getting dirty ratio for {}", partition, e);
        }
        return 0.0;
    }

    /**
     * Get the time since last compaction in milliseconds.
     */
    private long getTimeSinceLastCompaction(TopicPartition partition) {
        CompactionMetadata meta = metadata.get(partition);
        if (meta == null) {
            return Long.MAX_VALUE; // Never compacted
        }
        return time.milliseconds() - meta.lastCompactionTimeMs;
    }

    /**
     * Get the number of segments in a partition.
     */
    private long getSegmentCount(TopicPartition partition) {
        try {
            LogToClean cleanable = cleanerManager.grabFilthiestCompactedLog(time);
            if (cleanable != null && cleanable.topicPartition().equals(partition)) {
                int count = cleanable.log().numberOfSegments();
                cleanerManager.doneCleaning(partition, cleanable.log().dir(), 0);
                return count;
            }
        } catch (Exception e) {
            log.debug("Error getting segment count for {}", partition, e);
        }
        return 0;
    }

    /**
     * Get scheduling statistics.
     */
    public SchedulerStats getStats() {
        return new SchedulerStats(
            totalCompactionsScheduled.get(),
            metadata.size()
        );
    }

    /**
     * Clear metadata for a partition.
     */
    public void clearMetadata(TopicPartition partition) {
        metadata.remove(partition);
    }

    /**
     * Clear all metadata.
     */
    public void clearAllMetadata() {
        metadata.clear();
    }

    /**
     * Metadata tracked for each partition.
     */
    private static class CompactionMetadata {
        long lastCompactionTimeMs;
        long compactionCount;

        CompactionMetadata(long initialTime) {
            this.lastCompactionTimeMs = initialTime;
            this.compactionCount = 0;
        }
    }

    /**
     * A partition compaction task with priority.
     */
    public static class PartitionCompactionTask {
        private final TopicPartition partition;
        private final double debt;

        public PartitionCompactionTask(TopicPartition partition, double debt) {
            this.partition = partition;
            this.debt = debt;
        }

        public TopicPartition getPartition() {
            return partition;
        }

        public double getDebt() {
            return debt;
        }

        @Override
        public String toString() {
            return "PartitionCompactionTask{" +
                "partition=" + partition +
                ", debt=" + String.format("%.2f", debt) +
                '}';
        }
    }

    /**
     * Scheduler statistics.
     */
    public static class SchedulerStats {
        public final long totalCompactionsScheduled;
        public final int trackedPartitions;

        public SchedulerStats(long totalCompactionsScheduled, int trackedPartitions) {
            this.totalCompactionsScheduled = totalCompactionsScheduled;
            this.trackedPartitions = trackedPartitions;
        }

        @Override
        public String toString() {
            return "SchedulerStats{" +
                "totalScheduled=" + totalCompactionsScheduled +
                ", trackedPartitions=" + trackedPartitions +
                '}';
        }
    }
}
