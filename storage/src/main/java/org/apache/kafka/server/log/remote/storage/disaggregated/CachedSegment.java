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

import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Represents a segment cached locally.
 */
public class CachedSegment {
    private final SegmentLocation location;
    private final Records records;
    private final long sizeBytes;
    private final AtomicLong lastAccessTime;
    private final long creationTime;

    public CachedSegment(SegmentLocation location, Records records) {
        this.location = Objects.requireNonNull(location, "location cannot be null");
        this.records = Objects.requireNonNull(records, "records cannot be null");
        this.sizeBytes = records.sizeInBytes();
        this.lastAccessTime = new AtomicLong(System.currentTimeMillis());
        this.creationTime = System.currentTimeMillis();
    }

    public SegmentLocation getLocation() {
        return location;
    }

    public Records getRecords() {
        return records;
    }

    public long getSizeBytes() {
        return sizeBytes;
    }

    public long getLastAccessTime() {
        return lastAccessTime.get();
    }

    public long getCreationTime() {
        return creationTime;
    }

    /**
     * Records an access to this cached segment.
     */
    public void recordAccess() {
        lastAccessTime.set(System.currentTimeMillis());
    }

    /**
     * Reads data from this cached segment starting at the given offset.
     *
     * @param startOffset The offset to start reading from
     * @param maxBytes Maximum bytes to read
     * @return The records read
     */
    public Records read(long startOffset, int maxBytes) {
        recordAccess();
        // For simplicity, return the entire records object
        // In a real implementation, this would slice the records appropriately
        return records;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CachedSegment that = (CachedSegment) o;
        return Objects.equals(location, that.location);
    }

    @Override
    public int hashCode() {
        return Objects.hash(location);
    }

    @Override
    public String toString() {
        return "CachedSegment{" +
               "location=" + location +
               ", sizeBytes=" + sizeBytes +
               ", lastAccessTime=" + lastAccessTime.get() +
               ", creationTime=" + creationTime +
               '}';
    }
}
