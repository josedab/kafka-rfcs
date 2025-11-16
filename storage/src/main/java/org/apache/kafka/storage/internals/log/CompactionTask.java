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

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * A single compaction task that merges segments from one level to another.
 */
public class CompactionTask {
    private final List<LogSegment> segments;
    private final int sourceLevel;
    private final int targetLevel;
    private final long createdTimeMs;

    public CompactionTask(List<LogSegment> segments, int sourceLevel, int targetLevel) {
        this.segments = Objects.requireNonNull(segments, "segments cannot be null");
        this.sourceLevel = sourceLevel;
        this.targetLevel = targetLevel;
        this.createdTimeMs = System.currentTimeMillis();

        if (segments.isEmpty()) {
            throw new IllegalArgumentException("segments cannot be empty");
        }
    }

    /**
     * Get the segments to compact.
     *
     * @return Unmodifiable list of segments
     */
    public List<LogSegment> getSegments() {
        return Collections.unmodifiableList(segments);
    }

    /**
     * Get the source level for this compaction.
     *
     * @return The source level (0 for active segment)
     */
    public int getSourceLevel() {
        return sourceLevel;
    }

    /**
     * Get the target level for this compaction.
     *
     * @return The target level
     */
    public int getTargetLevel() {
        return targetLevel;
    }

    /**
     * Get the time this task was created.
     *
     * @return Creation time in milliseconds
     */
    public long getCreatedTimeMs() {
        return createdTimeMs;
    }

    /**
     * Get the total size of all segments in this task.
     *
     * @return Total size in bytes
     */
    public long getTotalSize() {
        return segments.stream()
            .mapToLong(LogSegment::size)
            .sum();
    }

    @Override
    public String toString() {
        return "CompactionTask{" +
            "segments=" + segments.size() +
            ", sourceLevel=" + sourceLevel +
            ", targetLevel=" + targetLevel +
            ", totalSize=" + getTotalSize() +
            '}';
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        CompactionTask that = (CompactionTask) o;
        return sourceLevel == that.sourceLevel &&
            targetLevel == that.targetLevel &&
            segments.equals(that.segments);
    }

    @Override
    public int hashCode() {
        return Objects.hash(segments, sourceLevel, targetLevel);
    }
}
