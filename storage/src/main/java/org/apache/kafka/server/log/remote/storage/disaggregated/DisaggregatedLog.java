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
import org.apache.kafka.common.record.MemoryRecords;
import org.apache.kafka.common.record.Records;
import org.apache.kafka.storage.internals.log.LogSegment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * A disaggregated log implementation where data is stored primarily in remote storage.
 * Local cache is used for recent segments only.
 *
 * This implementation transforms Kafka from tightly-coupled compute and storage to a fully
 * disaggregated architecture where brokers become stateless compute nodes.
 */
public class DisaggregatedLog implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(DisaggregatedLog.class);

    private final TopicPartition topicPartition;
    private final StreamingRemoteStorageManager remoteStorage;
    private final IntelligentLocalCache localCache;
    private final DisaggregatedMetadata metadata;
    private final DisaggregatedLogConfig config;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    // Active segment state
    private volatile LogSegment activeSegment;
    private volatile long nextOffsetToWrite;
    private volatile boolean closed = false;

    public DisaggregatedLog(
            TopicPartition topicPartition,
            StreamingRemoteStorageManager remoteStorage,
            IntelligentLocalCache localCache,
            DisaggregatedMetadata metadata,
            DisaggregatedLogConfig config) {
        this.topicPartition = Objects.requireNonNull(topicPartition, "topicPartition cannot be null");
        this.remoteStorage = Objects.requireNonNull(remoteStorage, "remoteStorage cannot be null");
        this.localCache = Objects.requireNonNull(localCache, "localCache cannot be null");
        this.metadata = Objects.requireNonNull(metadata, "metadata cannot be null");
        this.config = Objects.requireNonNull(config, "config cannot be null");
        this.nextOffsetToWrite = 0;

        log.info("Created DisaggregatedLog for partition {}", topicPartition);
    }

    /**
     * Appends records to the log.
     *
     * @param records The records to append
     * @return The offset of the first appended record
     */
    public long append(MemoryRecords records) {
        ensureNotClosed();
        lock.writeLock().lock();
        try {
            long startOffset = nextOffsetToWrite;

            // Get or create active segment
            LogSegment segment = getOrCreateActiveSegment();

            // Append to active segment (which is in cache)
            // In a real implementation, this would actually append to the segment
            log.debug("Appending {} bytes to segment at offset {} for partition {}",
                    records.sizeInBytes(), startOffset, topicPartition);

            // Update next offset
            nextOffsetToWrite += records.records().spliterator().getExactSizeIfKnown();

            // Check if segment is full and needs to be rolled
            if (shouldRollSegment(segment)) {
                rollSegment(segment);
            }

            return startOffset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Reads records from the log starting at the given offset.
     *
     * @param startOffset The offset to start reading from
     * @param maxBytes Maximum bytes to read
     * @return The records read
     */
    public Records read(long startOffset, int maxBytes) {
        ensureNotClosed();
        lock.readLock().lock();
        try {
            log.debug("Reading from offset {} for partition {}", startOffset, topicPartition);

            // Check local cache first
            if (localCache.contains(startOffset)) {
                log.debug("Cache hit for offset {} in partition {}", startOffset, topicPartition);
                return localCache.read(startOffset, maxBytes);
            }

            // Fetch from remote storage
            log.debug("Cache miss for offset {} in partition {}, fetching from remote",
                    startOffset, topicPartition);
            SegmentLocation location = metadata.findSegment(topicPartition, startOffset);

            if (location == null) {
                log.warn("No segment found for offset {} in partition {}", startOffset, topicPartition);
                return MemoryRecords.EMPTY;
            }

            // Fetch segment asynchronously
            CompletableFuture<Records> fetchFuture = remoteStorage.fetchSegmentAsync(location);

            // Prefetch adjacent segments for sequential reads
            if (config.isPrefetchEnabled()) {
                prefetchAdjacentSegments(location);
            }

            // Wait for fetch to complete
            Records records = fetchFuture.join();

            // Cache the fetched segment
            localCache.put(location, records);

            return records;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Gets the log start offset (earliest offset in the log).
     *
     * @return The log start offset
     */
    public long logStartOffset() {
        PartitionManifest manifest = metadata.getManifest(topicPartition);
        if (manifest == null) {
            return 0;
        }
        return manifest.getEarliestOffset();
    }

    /**
     * Gets the log end offset (next offset to be written).
     *
     * @return The log end offset
     */
    public long logEndOffset() {
        return nextOffsetToWrite;
    }

    /**
     * Flushes any buffered data to storage.
     */
    public void flush() {
        lock.readLock().lock();
        try {
            if (activeSegment != null) {
                log.debug("Flushing active segment for partition {}", topicPartition);
                // In a real implementation, this would flush the active segment
            }
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Closes the log and releases resources.
     */
    @Override
    public void close() {
        lock.writeLock().lock();
        try {
            if (!closed) {
                log.info("Closing DisaggregatedLog for partition {}", topicPartition);

                // Flush and upload active segment if it exists
                if (activeSegment != null) {
                    flush();
                    uploadActiveSegment();
                }

                closed = true;
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    private LogSegment getOrCreateActiveSegment() {
        if (activeSegment == null) {
            // In a real implementation, this would create a new LogSegment
            log.debug("Creating new active segment for partition {}", topicPartition);
            // activeSegment = new LogSegment(...);
        }
        return activeSegment;
    }

    private boolean shouldRollSegment(LogSegment segment) {
        // Check if segment should be rolled based on size or time
        if (segment == null) {
            return false;
        }

        // Simplified check - in real implementation would check actual size
        long segmentSize = 0; // segment.size();
        return segmentSize >= config.getSegmentSize();
    }

    private void rollSegment(LogSegment segment) {
        log.info("Rolling segment for partition {} at offset {}", topicPartition, nextOffsetToWrite);

        // Upload current segment to remote storage asynchronously
        CompletableFuture<SegmentLocation> uploadFuture = remoteStorage.uploadSegmentAsync(segment);

        // Don't wait for upload - create new active segment immediately
        activeSegment = null;
        getOrCreateActiveSegment();

        // Update metadata after successful upload
        uploadFuture.thenAccept(location -> {
            RemoteSegmentMetadata segmentMetadata = new RemoteSegmentMetadata(
                    segment.baseOffset(),
                    nextOffsetToWrite - 1,
                    segment.size(),
                    RemoteSegmentMetadata.StorageClass.STANDARD,
                    location,
                    System.currentTimeMillis()
            );
            metadata.markSegmentUploaded(topicPartition, segmentMetadata);
            log.info("Segment uploaded successfully for partition {} at offset {}",
                    topicPartition, segment.baseOffset());
        }).exceptionally(e -> {
            log.error("Failed to upload segment for partition {} at offset {}",
                    topicPartition, segment.baseOffset(), e);
            return null;
        });
    }

    private void uploadActiveSegment() {
        if (activeSegment != null) {
            log.info("Uploading active segment for partition {}", topicPartition);
            rollSegment(activeSegment);
        }
    }

    private void prefetchAdjacentSegments(SegmentLocation location) {
        // Prefetch next N segments based on configuration
        // This is a simplified implementation
        log.debug("Prefetching adjacent segments for partition {}", topicPartition);
    }

    private void ensureNotClosed() {
        if (closed) {
            throw new IllegalStateException("Log is closed");
        }
    }

    /**
     * Gets statistics about the log.
     *
     * @return A string with log statistics
     */
    public String getStats() {
        PartitionManifest manifest = metadata.getManifest(topicPartition);
        if (manifest == null) {
            return String.format("DisaggregatedLog{partition=%s, noMetadata=true}", topicPartition);
        }

        return String.format("DisaggregatedLog{partition=%s, segments=%d, size=%d bytes, range=[%d, %d]}",
                topicPartition,
                manifest.getSegments().size(),
                manifest.getTotalSize(),
                manifest.getEarliestOffset(),
                manifest.getLatestOffset());
    }
}
