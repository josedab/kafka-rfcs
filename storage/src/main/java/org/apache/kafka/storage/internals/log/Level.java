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

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.stream.Collectors;

/**
 * Represents a single level in the LSM tree.
 * Each level contains a sorted set of non-overlapping segments.
 */
public class Level {
    private final int levelNumber;
    private final long maxSizeBytes;
    private final ConcurrentSkipListSet<LogSegment> segments;

    public Level(int levelNumber, long maxSizeBytes) {
        this.levelNumber = levelNumber;
        this.maxSizeBytes = maxSizeBytes;
        this.segments = new ConcurrentSkipListSet<>(
            Comparator.comparingLong(LogSegment::baseOffset)
        );
    }

    /**
     * Add a segment to this level.
     *
     * @param segment The segment to add
     */
    public void addSegment(LogSegment segment) {
        segments.add(segment);
    }

    /**
     * Remove a segment from this level.
     *
     * @param segment The segment to remove
     * @return true if the segment was removed
     */
    public boolean removeSegment(LogSegment segment) {
        return segments.remove(segment);
    }

    /**
     * Get all segments in this level.
     *
     * @return List of segments sorted by base offset
     */
    public List<LogSegment> getSegments() {
        return new ArrayList<>(segments);
    }

    /**
     * Get the oldest segments in this level.
     *
     * @param count Number of segments to retrieve
     * @return List of oldest segments
     */
    public List<LogSegment> getOldestSegments(int count) {
        return segments.stream()
            .sorted(Comparator.comparingLong(LogSegment::baseOffset))
            .limit(count)
            .collect(Collectors.toList());
    }

    /**
     * Get segments that overlap with the given key range.
     *
     * @param keyRange The key range to check
     * @return List of overlapping segments
     */
    public List<LogSegment> getOverlappingSegments(KeyRange keyRange) {
        List<LogSegment> overlapping = new ArrayList<>();

        for (LogSegment segment : segments) {
            // For simplicity, we'll consider all segments as potentially overlapping
            // In a real implementation, each segment would maintain its key range
            // and we would check for actual overlap
            overlapping.add(segment);
        }

        return overlapping;
    }

    /**
     * Get the total size of all segments in this level.
     *
     * @return Total size in bytes
     */
    public long size() {
        return segments.stream()
            .mapToLong(LogSegment::size)
            .sum();
    }

    /**
     * Get the number of segments in this level.
     *
     * @return Number of segments
     */
    public int segmentCount() {
        return segments.size();
    }

    /**
     * Check if this level needs compaction based on size threshold.
     *
     * @return true if size exceeds max size
     */
    public boolean needsCompaction() {
        return size() > maxSizeBytes;
    }

    /**
     * Get the level number.
     *
     * @return The level number (0 is active segment)
     */
    public int getLevelNumber() {
        return levelNumber;
    }

    /**
     * Get the maximum size for this level.
     *
     * @return Max size in bytes
     */
    public long getMaxSizeBytes() {
        return maxSizeBytes;
    }

    /**
     * Calculate how much this level exceeds its target size.
     *
     * @return Bytes over target size, or 0 if not over
     */
    public long getOverage() {
        long currentSize = size();
        return currentSize > maxSizeBytes ? currentSize - maxSizeBytes : 0;
    }

    /**
     * Clear all segments from this level.
     */
    public void clear() {
        segments.clear();
    }

    /**
     * Check if this level is empty.
     *
     * @return true if there are no segments
     */
    public boolean isEmpty() {
        return segments.isEmpty();
    }

    @Override
    public String toString() {
        return "Level{" +
            "number=" + levelNumber +
            ", segments=" + segmentCount() +
            ", size=" + size() +
            ", maxSize=" + maxSizeBytes +
            ", needsCompaction=" + needsCompaction() +
            '}';
    }
}
