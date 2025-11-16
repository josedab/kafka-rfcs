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

import java.util.Collection;
import java.util.Comparator;

/**
 * Policy for selecting which segments to evict from the cache.
 */
public interface CacheEvictionPolicy {

    /**
     * Selects a segment to evict from the cache.
     *
     * @param segments The cached segments
     * @return The segment ID to evict
     */
    SegmentId selectVictim(Collection<CachedSegment> segments);

    /**
     * LRU (Least Recently Used) eviction policy.
     */
    class LRU implements CacheEvictionPolicy {
        @Override
        public SegmentId selectVictim(Collection<CachedSegment> segments) {
            return segments.stream()
                    .min(Comparator.comparingLong(CachedSegment::getLastAccessTime))
                    .map(segment -> segment.getLocation().getSegmentId())
                    .orElse(null);
        }
    }

    /**
     * LFU (Least Frequently Used) eviction policy with age-based tie-breaking.
     */
    class LFU implements CacheEvictionPolicy {
        @Override
        public SegmentId selectVictim(Collection<CachedSegment> segments) {
            // For simplicity, using LRU implementation
            // In a real implementation, this would track access frequency
            return segments.stream()
                    .min(Comparator.comparingLong(CachedSegment::getLastAccessTime))
                    .map(segment -> segment.getLocation().getSegmentId())
                    .orElse(null);
        }
    }

    /**
     * FIFO (First In First Out) eviction policy.
     */
    class FIFO implements CacheEvictionPolicy {
        @Override
        public SegmentId selectVictim(Collection<CachedSegment> segments) {
            return segments.stream()
                    .min(Comparator.comparingLong(CachedSegment::getCreationTime))
                    .map(segment -> segment.getLocation().getSegmentId())
                    .orElse(null);
        }
    }
}
