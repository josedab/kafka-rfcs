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

import java.util.Objects;

/**
 * Unique identifier for a segment in disaggregated storage.
 */
public class SegmentId implements Comparable<SegmentId> {
    private final TopicPartition topicPartition;
    private final long baseOffset;

    public SegmentId(TopicPartition topicPartition, long baseOffset) {
        this.topicPartition = Objects.requireNonNull(topicPartition, "topicPartition cannot be null");
        this.baseOffset = baseOffset;
    }

    public TopicPartition getTopicPartition() {
        return topicPartition;
    }

    public long getBaseOffset() {
        return baseOffset;
    }

    @Override
    public int compareTo(SegmentId other) {
        int partitionComparison = this.topicPartition.toString().compareTo(other.topicPartition.toString());
        if (partitionComparison != 0) {
            return partitionComparison;
        }
        return Long.compare(this.baseOffset, other.baseOffset);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SegmentId segmentId = (SegmentId) o;
        return baseOffset == segmentId.baseOffset &&
               Objects.equals(topicPartition, segmentId.topicPartition);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topicPartition, baseOffset);
    }

    @Override
    public String toString() {
        return "SegmentId{" +
               "topicPartition=" + topicPartition +
               ", baseOffset=" + baseOffset +
               '}';
    }
}
