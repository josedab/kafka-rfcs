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
 * Represents the location of a segment in remote storage.
 * Contains references to the data, index, and time index objects.
 */
public class SegmentLocation {
    private final SegmentId segmentId;
    private final String dataKey;
    private final String indexKey;
    private final String timeIndexKey;
    private final String txnIndexKey;
    private final String bucket;

    public SegmentLocation(
            SegmentId segmentId,
            String bucket,
            String dataKey,
            String indexKey,
            String timeIndexKey,
            String txnIndexKey) {
        this.segmentId = Objects.requireNonNull(segmentId, "segmentId cannot be null");
        this.bucket = Objects.requireNonNull(bucket, "bucket cannot be null");
        this.dataKey = Objects.requireNonNull(dataKey, "dataKey cannot be null");
        this.indexKey = Objects.requireNonNull(indexKey, "indexKey cannot be null");
        this.timeIndexKey = Objects.requireNonNull(timeIndexKey, "timeIndexKey cannot be null");
        this.txnIndexKey = txnIndexKey; // Can be null for non-transactional segments
    }

    public SegmentId getSegmentId() {
        return segmentId;
    }

    public String getBucket() {
        return bucket;
    }

    public String getDataKey() {
        return dataKey;
    }

    public String getIndexKey() {
        return indexKey;
    }

    public String getTimeIndexKey() {
        return timeIndexKey;
    }

    public String getTxnIndexKey() {
        return txnIndexKey;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SegmentLocation that = (SegmentLocation) o;
        return Objects.equals(segmentId, that.segmentId) &&
               Objects.equals(bucket, that.bucket) &&
               Objects.equals(dataKey, that.dataKey) &&
               Objects.equals(indexKey, that.indexKey) &&
               Objects.equals(timeIndexKey, that.timeIndexKey) &&
               Objects.equals(txnIndexKey, that.txnIndexKey);
    }

    @Override
    public int hashCode() {
        return Objects.hash(segmentId, bucket, dataKey, indexKey, timeIndexKey, txnIndexKey);
    }

    @Override
    public String toString() {
        return "SegmentLocation{" +
               "segmentId=" + segmentId +
               ", bucket='" + bucket + '\'' +
               ", dataKey='" + dataKey + '\'' +
               ", indexKey='" + indexKey + '\'' +
               ", timeIndexKey='" + timeIndexKey + '\'' +
               ", txnIndexKey='" + txnIndexKey + '\'' +
               '}';
    }
}
