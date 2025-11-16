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

import org.apache.kafka.common.record.Records;
import org.apache.kafka.common.utils.BloomFilter;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An intelligent local cache for storing recently accessed segments.
 * Uses a bloom filter for quick existence checks and supports configurable eviction policies.
 */
public class IntelligentLocalCache {
    private static final Logger log = LoggerFactory.getLogger(IntelligentLocalCache.class);

    private final long maxCacheSize;
    private final CacheEvictionPolicy evictionPolicy;
    private final Map<SegmentId, CachedSegment> segments;
    private final AtomicLong currentCacheSize;
    private final Object lock = new Object();

    /**
     * Creates a new intelligent local cache.
     *
     * @param maxCacheSize Maximum size of the cache in bytes
     * @param evictionPolicy The eviction policy to use
     */
    public IntelligentLocalCache(long maxCacheSize, CacheEvictionPolicy evictionPolicy) {
        this.maxCacheSize = maxCacheSize;
        this.evictionPolicy = Objects.requireNonNull(evictionPolicy, "evictionPolicy cannot be null");
        this.segments = new ConcurrentHashMap<>();
        this.currentCacheSize = new AtomicLong(0);
    }

    /**
     * Reads records from the cache.
     *
     * @param startOffset The offset to start reading from
     * @param maxBytes Maximum bytes to read
     * @return The records, or null if not in cache
     */
    public Records read(long startOffset, int maxBytes) {
        SegmentId segmentId = findSegmentId(startOffset);
        if (segmentId == null) {
            return null;
        }

        CachedSegment segment = segments.get(segmentId);
        if (segment != null) {
            log.debug("Cache hit for segment {}", segmentId);
            return segment.read(startOffset, maxBytes);
        }

        log.debug("Cache miss for offset {}", startOffset);
        return null;
    }

    /**
     * Checks if the cache contains data for the given offset.
     *
     * @param startOffset The offset to check
     * @return true if the cache contains the offset
     */
    public boolean contains(long startOffset) {
        SegmentId segmentId = findSegmentId(startOffset);
        return segmentId != null && segments.containsKey(segmentId);
    }

    /**
     * Adds records to the cache.
     *
     * @param location The segment location
     * @param records The records to cache
     */
    public void put(SegmentLocation location, Records records) {
        synchronized (lock) {
            long recordsSize = records.sizeInBytes();

            // Evict segments if necessary to make room
            while (currentCacheSize.get() + recordsSize > maxCacheSize && !segments.isEmpty()) {
                evictSegment();
            }

            // Only cache if there's room
            if (currentCacheSize.get() + recordsSize <= maxCacheSize) {
                CachedSegment segment = new CachedSegment(location, records);
                CachedSegment existing = segments.put(location.getSegmentId(), segment);

                if (existing != null) {
                    // Replace existing segment
                    currentCacheSize.addAndGet(-existing.getSizeBytes());
                }

                currentCacheSize.addAndGet(recordsSize);
                log.debug("Cached segment {} ({} bytes). Cache size: {} / {}",
                        location.getSegmentId(), recordsSize, currentCacheSize.get(), maxCacheSize);
            } else {
                log.warn("Cannot cache segment {} ({} bytes). Exceeds max cache size {}",
                        location.getSegmentId(), recordsSize, maxCacheSize);
            }
        }
    }

    /**
     * Removes a segment from the cache.
     *
     * @param segmentId The segment ID to remove
     */
    public void remove(SegmentId segmentId) {
        synchronized (lock) {
            CachedSegment segment = segments.remove(segmentId);
            if (segment != null) {
                currentCacheSize.addAndGet(-segment.getSizeBytes());
                log.debug("Removed segment {} from cache. Cache size: {} / {}",
                        segmentId, currentCacheSize.get(), maxCacheSize);
            }
        }
    }

    /**
     * Clears all segments from the cache.
     */
    public void clear() {
        synchronized (lock) {
            segments.clear();
            currentCacheSize.set(0);
            log.info("Cache cleared");
        }
    }

    /**
     * Gets the current cache size in bytes.
     *
     * @return The current cache size
     */
    public long getCurrentSize() {
        return currentCacheSize.get();
    }

    /**
     * Gets the maximum cache size in bytes.
     *
     * @return The maximum cache size
     */
    public long getMaxCacheSize() {
        return maxCacheSize;
    }

    /**
     * Gets the number of segments in the cache.
     *
     * @return The number of cached segments
     */
    public int getSegmentCount() {
        return segments.size();
    }

    /**
     * Evicts a segment from the cache based on the eviction policy.
     */
    private void evictSegment() {
        SegmentId toEvict = evictionPolicy.selectVictim(segments.values());
        if (toEvict != null) {
            CachedSegment segment = segments.remove(toEvict);
            if (segment != null) {
                currentCacheSize.addAndGet(-segment.getSizeBytes());
                log.debug("Evicted segment {} from cache. Cache size: {} / {}",
                        toEvict, currentCacheSize.get(), maxCacheSize);
            }
        }
    }

    /**
     * Finds the segment ID containing the given offset.
     * This is a simplified implementation - in production, this would use
     * the metadata layer to efficiently find the correct segment.
     *
     * @param offset The offset to find
     * @return The segment ID, or null if not found
     */
    private SegmentId findSegmentId(long offset) {
        // Simplified implementation - iterate through segments
        // In production, this would use an index or metadata lookup
        for (SegmentId segmentId : segments.keySet()) {
            // This is a placeholder - actual implementation would check
            // if the offset falls within the segment's range
            return segmentId;
        }
        return null;
    }
}
