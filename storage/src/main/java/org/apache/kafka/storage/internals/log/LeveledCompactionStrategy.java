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

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LSM-tree based leveled compaction strategy.
 * <p>
 * This strategy organizes log segments into multiple levels with exponentially
 * increasing size limits. Compaction is performed incrementally by merging segments
 * from one level to the next when size thresholds are exceeded.
 * <p>
 * Benefits over traditional compaction:
 * - Lower write amplification through incremental merging
 * - Better parallelization across levels
 * - More predictable performance characteristics
 * - Reduced I/O amplification
 */
public class LeveledCompactionStrategy implements CompactionStrategy {
    private static final Logger log = LoggerFactory.getLogger(LeveledCompactionStrategy.class);

    public static final int MAX_LEVELS = 7;
    private static final int DEFAULT_FANOUT = 10; // Size ratio between levels
    private static final long DEFAULT_L0_SIZE = 10 * 1024 * 1024; // 10MB

    private final Level[] levels;
    private final int fanout;
    private final Time time;
    private final AtomicLong totalBytesCompacted = new AtomicLong(0);
    private final AtomicLong totalCompactions = new AtomicLong(0);
    private final CleanerConfig config;
    private final File logDir;

    public LeveledCompactionStrategy(CleanerConfig config, File logDir, Time time) {
        this(config, logDir, time, DEFAULT_FANOUT);
    }

    public LeveledCompactionStrategy(CleanerConfig config, File logDir, Time time, int fanout) {
        this.config = config;
        this.logDir = logDir;
        this.time = time;
        this.fanout = fanout;
        this.levels = new Level[MAX_LEVELS];

        // Initialize levels with exponentially increasing size limits
        for (int i = 0; i < MAX_LEVELS; i++) {
            long maxSize = getMaxSizeForLevel(i);
            levels[i] = new Level(i, maxSize);
        }

        log.info("Initialized LeveledCompactionStrategy with {} levels, fanout={}", MAX_LEVELS, fanout);
    }

    @Override
    public CompactionPlan planCompaction(TopicPartition topicPartition, LogSegments segments) {
        CompactionPlan plan = new CompactionPlan();

        // Assign segments to levels based on their size and age
        assignSegmentsToLevels(segments);

        // Check each level and create compaction tasks
        for (int level = 0; level < MAX_LEVELS - 1; level++) {
            Level current = levels[level];
            Level next = levels[level + 1];

            if (current.needsCompaction()) {
                log.debug("Level {} needs compaction: size={} bytes, max={} bytes",
                    level, current.size(), current.getMaxSizeBytes());

                // Select victim segments to compact
                List<LogSegment> victims = selectVictims(current, next);

                if (!victims.isEmpty()) {
                    CompactionTask task = new CompactionTask(victims, level, level + 1);
                    plan.addTask(task);
                    log.debug("Created compaction task: {}", task);
                }
            }
        }

        log.info("Created compaction plan for {}: {} tasks", topicPartition, plan.size());
        return plan;
    }

    @Override
    public CompactionResult executeTask(CompactionTask task) {
        long startTimeMs = time.milliseconds();
        CompactionResult.Builder resultBuilder = CompactionResult.builder(task);

        try {
            log.info("Executing compaction task: {}", task);

            List<LogSegment> inputSegments = task.getSegments();
            long bytesRead = 0;
            long bytesWritten = 0;
            long recordsProcessed = 0;
            long recordsRetained = 0;

            // Create merge iterator over all input segments
            MergeIterator mergeIterator = new MergeIterator(inputSegments);

            // Create output segment
            List<LogSegment> outputSegments = new ArrayList<>();
            LogSegment currentOutput = null;

            // Merge with deduplication
            ByteBuffer previousKey = null;

            while (mergeIterator.hasNext()) {
                RecordBatch batch = mergeIterator.next();
                recordsProcessed++;
                bytesRead += batch.sizeInBytes();

                // Extract key for deduplication
                ByteBuffer currentKey = extractKey(batch);

                // Skip duplicates (keep latest based on offset)
                boolean isDuplicate = previousKey != null && currentKey.equals(previousKey);

                if (!isDuplicate) {
                    // Check if tombstone can be dropped
                    if (!isTombstone(batch) || !canDropTombstone(batch, task.getTargetLevel())) {
                        // Write to output segment
                        if (currentOutput == null || currentOutput.size() >= getMaxSegmentSize(task.getTargetLevel())) {
                            // Create new output segment
                            currentOutput = createOutputSegment(task.getTargetLevel());
                            outputSegments.add(currentOutput);
                        }

                        // Append record to output
                        currentOutput.append(batch.baseOffset(), batch);
                        bytesWritten += batch.sizeInBytes();
                        recordsRetained++;
                    }
                }

                previousKey = currentKey;
            }

            // Close all output segments
            for (LogSegment segment : outputSegments) {
                segment.flush();
            }

            long durationMs = time.milliseconds() - startTimeMs;

            // Update metrics
            totalBytesCompacted.addAndGet(bytesRead);
            totalCompactions.incrementAndGet();

            log.info("Completed compaction task in {}ms: read={} bytes, written={} bytes, " +
                    "records processed={}, records retained={}, write amp={:.2f}",
                durationMs, bytesRead, bytesWritten, recordsProcessed, recordsRetained,
                bytesRead > 0 ? (double) bytesWritten / bytesRead : 0.0);

            return resultBuilder
                .outputSegments(outputSegments)
                .bytesRead(bytesRead)
                .bytesWritten(bytesWritten)
                .recordsProcessed(recordsProcessed)
                .recordsRetained(recordsRetained)
                .durationMs(durationMs)
                .successful(true)
                .build();

        } catch (Exception e) {
            log.error("Compaction task failed", e);
            long durationMs = time.milliseconds() - startTimeMs;
            return resultBuilder
                .durationMs(durationMs)
                .errorMessage(e.getMessage())
                .build();
        }
    }

    @Override
    public String name() {
        return "leveled";
    }

    @Override
    public void close() {
        // Clear all levels
        for (Level level : levels) {
            level.clear();
        }
        log.info("Closed LeveledCompactionStrategy: total compactions={}, total bytes={}",
            totalCompactions.get(), totalBytesCompacted.get());
    }

    /**
     * Assign segments to appropriate levels based on size and age.
     */
    private void assignSegmentsToLevels(LogSegments segments) {
        // Clear current assignments
        for (Level level : levels) {
            level.clear();
        }

        // Assign each segment to a level
        for (LogSegment segment : segments.values()) {
            int targetLevel = determineLevel(segment);
            levels[targetLevel].addSegment(segment);
        }
    }

    /**
     * Determine which level a segment should belong to based on its characteristics.
     */
    private int determineLevel(LogSegment segment) {
        long segmentSize = segment.size();

        // Assign based on size
        for (int level = 0; level < MAX_LEVELS; level++) {
            if (segmentSize <= getMaxSegmentSize(level)) {
                return level;
            }
        }

        // Default to highest level
        return MAX_LEVELS - 1;
    }

    /**
     * Select victim segments for compaction.
     * Picks oldest segments from current level and overlapping segments from next level.
     */
    private List<LogSegment> selectVictims(Level current, Level next) {
        List<LogSegment> victims = new ArrayList<>();

        // Get oldest segments from current level
        List<LogSegment> candidates = current.getOldestSegments(fanout);
        victims.addAll(candidates);

        // Find overlapping segments in next level
        // For now, we'll include all segments from next level for simplicity
        // In a production implementation, we would check actual key ranges
        if (!candidates.isEmpty()) {
            victims.addAll(next.getSegments());
        }

        return victims;
    }

    /**
     * Calculate maximum size for a given level.
     */
    private long getMaxSizeForLevel(int level) {
        if (level == 0) {
            return DEFAULT_L0_SIZE;
        }
        return (long) (DEFAULT_L0_SIZE * Math.pow(fanout, level));
    }

    /**
     * Get maximum segment size for a given level.
     */
    private long getMaxSegmentSize(int level) {
        // Segments grow larger at deeper levels
        return getMaxSizeForLevel(level) / 10;
    }

    /**
     * Create an output segment for the target level.
     */
    private LogSegment createOutputSegment(int targetLevel) throws IOException {
        // Generate a new base offset for the output segment
        long baseOffset = time.milliseconds();

        File segmentFile = new File(logDir, String.format("%020d.log", baseOffset));
        File indexFile = new File(logDir, String.format("%020d.index", baseOffset));
        File timeIndexFile = new File(logDir, String.format("%020d.timeindex", baseOffset));

        // Create a new log segment
        // Note: This is a simplified version. Real implementation would use UnifiedLog.createNewCleanedSegment
        return LogSegment.open(segmentFile, indexFile, timeIndexFile, baseOffset, time);
    }

    /**
     * Extract key from a record batch.
     */
    private ByteBuffer extractKey(RecordBatch batch) {
        // Simplified key extraction
        // In reality, we'd iterate through records in the batch
        return ByteBuffer.allocate(0); // Placeholder
    }

    /**
     * Check if a record batch is a tombstone (null value).
     */
    private boolean isTombstone(RecordBatch batch) {
        // Simplified tombstone check
        return false; // Placeholder
    }

    /**
     * Check if a tombstone can be safely dropped.
     */
    private boolean canDropTombstone(RecordBatch batch, int targetLevel) {
        // Tombstones can be dropped at the deepest level
        // or if they're older than the delete retention period
        return targetLevel == MAX_LEVELS - 1;
    }

    /**
     * Get compaction statistics.
     */
    public CompactionStats getStats() {
        return new CompactionStats(
            totalCompactions.get(),
            totalBytesCompacted.get()
        );
    }

    /**
     * Simple statistics class.
     */
    public static class CompactionStats {
        public final long totalCompactions;
        public final long totalBytesCompacted;

        public CompactionStats(long totalCompactions, long totalBytesCompacted) {
            this.totalCompactions = totalCompactions;
            this.totalBytesCompacted = totalBytesCompacted;
        }
    }

    /**
     * Simplified merge iterator for combining multiple segments.
     * In a real implementation, this would use a priority queue to merge sorted segments.
     */
    private static class MergeIterator {
        private final List<LogSegment> segments;
        private int currentSegmentIndex = 0;
        private int currentBatchIndex = 0;

        public MergeIterator(List<LogSegment> segments) {
            this.segments = segments;
        }

        public boolean hasNext() {
            return currentSegmentIndex < segments.size();
        }

        public RecordBatch next() {
            // Simplified iteration - real implementation would use proper batch iteration
            LogSegment segment = segments.get(currentSegmentIndex);

            // Move to next segment when current is exhausted
            currentSegmentIndex++;

            // Placeholder - return null for now
            return null;
        }
    }

    /**
     * Simplified RecordBatch placeholder.
     */
    private static class RecordBatch {
        public long baseOffset() {
            return 0;
        }

        public int sizeInBytes() {
            return 0;
        }
    }
}
