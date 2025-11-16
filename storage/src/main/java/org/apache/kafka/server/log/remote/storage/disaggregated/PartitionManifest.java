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
package org.apache.kafka.server.log.remote.storage.disaggregated;

import org.apache.kafka.common.TopicPartition;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Manifest containing metadata about all segments for a partition.
 * This is stored in KRaft consensus log for durability.
 */
public class PartitionManifest {
    private final TopicPartition partition;
    private final List<RemoteSegmentMetadata> segments;
    private final long localRetentionMs;  // How long to keep in cache
    private final long remoteRetentionMs; // How long to keep in remote storage
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    public PartitionManifest(
            TopicPartition partition,
            long localRetentionMs,
            long remoteRetentionMs) {
        this.partition = Objects.requireNonNull(partition, "partition cannot be null");
        this.segments = new ArrayList<>();
        this.localRetentionMs = localRetentionMs;
        this.remoteRetentionMs = remoteRetentionMs;
    }

    public TopicPartition getPartition() {
        return partition;
    }

    public long getLocalRetentionMs() {
        return localRetentionMs;
    }

    public long getRemoteRetentionMs() {
        return remoteRetentionMs;
    }

    /**
     * Finds the segment containing the given offset.
     *
     * @param offset The offset to find
     * @return The segment location, or null if not found
     */
    public SegmentLocation findSegment(long offset) {
        lock.readLock().lock();
        try {
            // Binary search through segment list
            int idx = Collections.binarySearch(segments, offset,
                    (segment, targetOffset) -> {
                        if (targetOffset < segment.getStartOffset()) return 1;
                        if (targetOffset > segment.getEndOffset()) return -1;
                        return 0;
                    });

            if (idx >= 0) {
                return segments.get(idx).getLocation();
            }
            return null;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Adds a new segment to the manifest.
     *
     * @param segmentMetadata The segment metadata to add
     */
    public void addSegment(RemoteSegmentMetadata segmentMetadata) {
        lock.writeLock().lock();
        try {
            segments.add(segmentMetadata);
            // Keep segments sorted by start offset
            segments.sort((s1, s2) -> Long.compare(s1.getStartOffset(), s2.getStartOffset()));
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Removes a segment from the manifest.
     *
     * @param startOffset The start offset of the segment to remove
     * @return true if the segment was removed
     */
    public boolean removeSegment(long startOffset) {
        lock.writeLock().lock();
        try {
            return segments.removeIf(segment -> segment.getStartOffset() == startOffset);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Gets all segments in the manifest.
     *
     * @return An immutable list of segments
     */
    public List<RemoteSegmentMetadata> getSegments() {
        lock.readLock().lock();
        try {
            return Collections.unmodifiableList(new ArrayList<>(segments));
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Gets the earliest offset in remote storage.
     *
     * @return The earliest offset, or -1 if no segments
     */
    public long getEarliestOffset() {
        lock.readLock().lock();
        try {
            if (segments.isEmpty()) {
                return -1;
            }
            return segments.get(0).getStartOffset();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Gets the latest offset in remote storage.
     *
     * @return The latest offset, or -1 if no segments
     */
    public long getLatestOffset() {
        lock.readLock().lock();
        try {
            if (segments.isEmpty()) {
                return -1;
            }
            return segments.get(segments.size() - 1).getEndOffset();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Gets the total size of all segments in bytes.
     *
     * @return The total size
     */
    public long getTotalSize() {
        lock.readLock().lock();
        try {
            return segments.stream()
                    .mapToLong(RemoteSegmentMetadata::getSizeBytes)
                    .sum();
        } finally {
            lock.readLock().unlock();
        }
    }

    @Override
    public String toString() {
        return "PartitionManifest{" +
               "partition=" + partition +
               ", segmentCount=" + segments.size() +
               ", localRetentionMs=" + localRetentionMs +
               ", remoteRetentionMs=" + remoteRetentionMs +
               ", earliestOffset=" + getEarliestOffset() +
               ", latestOffset=" + getLatestOffset() +
               '}';
    }
}
