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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages metadata for disaggregated storage.
 * This metadata is stored in KRaft consensus log for durability and consistency.
 */
public class DisaggregatedMetadata {
    private static final Logger log = LoggerFactory.getLogger(DisaggregatedMetadata.class);

    private final Map<TopicPartition, PartitionManifest> manifests;
    private final long defaultLocalRetentionMs;
    private final long defaultRemoteRetentionMs;

    public DisaggregatedMetadata(long defaultLocalRetentionMs, long defaultRemoteRetentionMs) {
        this.manifests = new ConcurrentHashMap<>();
        this.defaultLocalRetentionMs = defaultLocalRetentionMs;
        this.defaultRemoteRetentionMs = defaultRemoteRetentionMs;
    }

    /**
     * Gets or creates a partition manifest.
     *
     * @param partition The topic partition
     * @return The partition manifest
     */
    public PartitionManifest getOrCreateManifest(TopicPartition partition) {
        return manifests.computeIfAbsent(partition,
                tp -> new PartitionManifest(tp, defaultLocalRetentionMs, defaultRemoteRetentionMs));
    }

    /**
     * Gets a partition manifest.
     *
     * @param partition The topic partition
     * @return The partition manifest, or null if not found
     */
    public PartitionManifest getManifest(TopicPartition partition) {
        return manifests.get(partition);
    }

    /**
     * Finds the segment containing the given offset.
     *
     * @param partition The topic partition
     * @param offset The offset to find
     * @return The segment location, or null if not found
     */
    public SegmentLocation findSegment(TopicPartition partition, long offset) {
        PartitionManifest manifest = manifests.get(partition);
        if (manifest == null) {
            return null;
        }
        return manifest.findSegment(offset);
    }

    /**
     * Marks a segment as uploaded to remote storage.
     *
     * @param partition The topic partition
     * @param segmentMetadata The segment metadata
     */
    public void markSegmentUploaded(TopicPartition partition, RemoteSegmentMetadata segmentMetadata) {
        Objects.requireNonNull(partition, "partition cannot be null");
        Objects.requireNonNull(segmentMetadata, "segmentMetadata cannot be null");

        PartitionManifest manifest = getOrCreateManifest(partition);
        manifest.addSegment(segmentMetadata);

        log.info("Marked segment uploaded for partition {}: {}", partition, segmentMetadata);
    }

    /**
     * Marks a segment as deleted from remote storage.
     *
     * @param partition The topic partition
     * @param startOffset The start offset of the segment
     * @return true if the segment was deleted
     */
    public boolean markSegmentDeleted(TopicPartition partition, long startOffset) {
        Objects.requireNonNull(partition, "partition cannot be null");

        PartitionManifest manifest = manifests.get(partition);
        if (manifest == null) {
            return false;
        }

        boolean removed = manifest.removeSegment(startOffset);
        if (removed) {
            log.info("Marked segment deleted for partition {}: offset {}", partition, startOffset);
        }
        return removed;
    }

    /**
     * Removes all metadata for a partition.
     *
     * @param partition The topic partition
     */
    public void removePartition(TopicPartition partition) {
        PartitionManifest removed = manifests.remove(partition);
        if (removed != null) {
            log.info("Removed partition manifest for {}", partition);
        }
    }

    /**
     * Gets statistics about the metadata.
     *
     * @return A string with metadata statistics
     */
    public String getStats() {
        int totalSegments = manifests.values().stream()
                .mapToInt(m -> m.getSegments().size())
                .sum();

        long totalSize = manifests.values().stream()
                .mapToLong(PartitionManifest::getTotalSize)
                .sum();

        return String.format("DisaggregatedMetadata{partitions=%d, segments=%d, totalSize=%d bytes}",
                manifests.size(), totalSegments, totalSize);
    }
}
