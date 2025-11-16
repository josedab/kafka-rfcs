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

import java.util.Objects;

/**
 * Metadata about a segment stored in remote storage.
 */
public class RemoteSegmentMetadata {
    private final long startOffset;
    private final long endOffset;
    private final long sizeBytes;
    private final StorageClass storageClass;
    private final SegmentLocation location;
    private final long uploadTimestamp;

    public enum StorageClass {
        STANDARD,
        INFREQUENT_ACCESS,
        GLACIER
    }

    public RemoteSegmentMetadata(
            long startOffset,
            long endOffset,
            long sizeBytes,
            StorageClass storageClass,
            SegmentLocation location,
            long uploadTimestamp) {
        this.startOffset = startOffset;
        this.endOffset = endOffset;
        this.sizeBytes = sizeBytes;
        this.storageClass = Objects.requireNonNull(storageClass, "storageClass cannot be null");
        this.location = Objects.requireNonNull(location, "location cannot be null");
        this.uploadTimestamp = uploadTimestamp;
    }

    public long getStartOffset() {
        return startOffset;
    }

    public long getEndOffset() {
        return endOffset;
    }

    public long getSizeBytes() {
        return sizeBytes;
    }

    public StorageClass getStorageClass() {
        return storageClass;
    }

    public SegmentLocation getLocation() {
        return location;
    }

    public long getUploadTimestamp() {
        return uploadTimestamp;
    }

    public boolean containsOffset(long offset) {
        return offset >= startOffset && offset <= endOffset;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RemoteSegmentMetadata that = (RemoteSegmentMetadata) o;
        return startOffset == that.startOffset &&
               endOffset == that.endOffset &&
               sizeBytes == that.sizeBytes &&
               uploadTimestamp == that.uploadTimestamp &&
               storageClass == that.storageClass &&
               Objects.equals(location, that.location);
    }

    @Override
    public int hashCode() {
        return Objects.hash(startOffset, endOffset, sizeBytes, storageClass, location, uploadTimestamp);
    }

    @Override
    public String toString() {
        return "RemoteSegmentMetadata{" +
               "startOffset=" + startOffset +
               ", endOffset=" + endOffset +
               ", sizeBytes=" + sizeBytes +
               ", storageClass=" + storageClass +
               ", location=" + location +
               ", uploadTimestamp=" + uploadTimestamp +
               '}';
    }
}
