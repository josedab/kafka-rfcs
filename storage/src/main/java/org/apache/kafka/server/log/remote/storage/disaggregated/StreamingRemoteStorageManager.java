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
import org.apache.kafka.common.compress.Compression;
import org.apache.kafka.common.record.FileRecords;
import org.apache.kafka.common.record.Records;
import org.apache.kafka.storage.internals.log.LogSegment;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.zip.GZIPOutputStream;

/**
 * Manages streaming uploads and downloads to/from remote storage.
 * Handles compression, multipart uploads, and parallel operations.
 */
public class StreamingRemoteStorageManager {
    private static final Logger log = LoggerFactory.getLogger(StreamingRemoteStorageManager.class);

    private static final int MULTIPART_THRESHOLD = 100 * 1024 * 1024; // 100MB
    private static final int MULTIPART_SIZE = 10 * 1024 * 1024; // 10MB per part
    private static final String COMPRESSION_ALGORITHM = "gzip";

    private final ObjectStorageClient client;
    private final String bucket;
    private final ExecutorService uploadExecutor;
    private final ExecutorService downloadExecutor;
    private final boolean compressionEnabled;

    public StreamingRemoteStorageManager(
            ObjectStorageClient client,
            String bucket,
            int uploadThreads,
            int downloadThreads,
            boolean compressionEnabled) {
        this.client = Objects.requireNonNull(client, "client cannot be null");
        this.bucket = Objects.requireNonNull(bucket, "bucket cannot be null");
        this.uploadExecutor = Executors.newFixedThreadPool(uploadThreads);
        this.downloadExecutor = Executors.newFixedThreadPool(downloadThreads);
        this.compressionEnabled = compressionEnabled;
    }

    /**
     * Uploads a segment asynchronously to remote storage.
     *
     * @param segment The log segment to upload
     * @return A future that completes when the upload is done
     */
    public CompletableFuture<SegmentLocation> uploadSegmentAsync(LogSegment segment) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                log.info("Starting upload for segment {}", segment.baseOffset());

                TopicPartition tp = segment.topicPartition();
                long baseOffset = segment.baseOffset();

                // Generate object keys
                String dataKey = generateObjectKey(tp, baseOffset, "log");
                String indexKey = generateObjectKey(tp, baseOffset, "index");
                String timeIndexKey = generateObjectKey(tp, baseOffset, "timeindex");
                String txnIndexKey = generateObjectKey(tp, baseOffset, "txnindex");

                // Read segment data
                byte[] data = readSegmentData(segment);

                // Compress if enabled
                if (compressionEnabled) {
                    data = compress(data);
                    log.debug("Compressed segment {} from {} to {} bytes",
                            baseOffset, segment.size(), data.length);
                }

                // Upload based on size
                CompletableFuture<Void> dataUpload;
                if (data.length > MULTIPART_THRESHOLD) {
                    dataUpload = uploadMultipart(dataKey, data);
                } else {
                    dataUpload = uploadDirect(dataKey, data);
                }

                // Upload indexes in parallel
                CompletableFuture<Void> indexUpload = uploadIndex(indexKey, segment);
                CompletableFuture<Void> timeIndexUpload = uploadTimeIndex(timeIndexKey, segment);
                CompletableFuture<Void> txnIndexUpload = uploadTxnIndex(txnIndexKey, segment);

                // Wait for all uploads to complete
                CompletableFuture.allOf(dataUpload, indexUpload, timeIndexUpload, txnIndexUpload).join();

                log.info("Successfully uploaded segment {}", baseOffset);

                SegmentId segmentId = new SegmentId(tp, baseOffset);
                return new SegmentLocation(segmentId, bucket, dataKey, indexKey, timeIndexKey, txnIndexKey);
            } catch (Exception e) {
                log.error("Failed to upload segment {}", segment.baseOffset(), e);
                throw new RuntimeException("Failed to upload segment", e);
            }
        }, uploadExecutor);
    }

    /**
     * Fetches a segment asynchronously from remote storage.
     *
     * @param location The segment location
     * @return A future containing the segment records
     */
    public CompletableFuture<Records> fetchSegmentAsync(SegmentLocation location) {
        return CompletableFuture.supplyAsync(() -> {
            try {
                log.info("Starting download for segment {}", location.getSegmentId());

                // Parallel fetch of data and indexes
                CompletableFuture<byte[]> dataFuture = client.getObjectAsync(location.getDataKey());
                CompletableFuture<byte[]> indexFuture = client.getObjectAsync(location.getIndexKey());
                CompletableFuture<byte[]> timeIndexFuture = client.getObjectAsync(location.getTimeIndexKey());

                // Wait for data to be downloaded
                byte[] data = dataFuture.join();

                // Decompress if needed
                if (compressionEnabled) {
                    data = decompress(data);
                }

                // Wait for indexes
                byte[] index = indexFuture.join();
                byte[] timeIndex = timeIndexFuture.join();

                log.info("Successfully downloaded segment {}", location.getSegmentId());

                // Reconstruct records
                return reconstructRecords(data, index, timeIndex);
            } catch (Exception e) {
                log.error("Failed to fetch segment {}", location.getSegmentId(), e);
                throw new RuntimeException("Failed to fetch segment", e);
            }
        }, downloadExecutor);
    }

    /**
     * Deletes a segment from remote storage.
     *
     * @param location The segment location
     * @return A future that completes when deletion is done
     */
    public CompletableFuture<Void> deleteSegmentAsync(SegmentLocation location) {
        return CompletableFuture.allOf(
                client.deleteObjectAsync(location.getDataKey()),
                client.deleteObjectAsync(location.getIndexKey()),
                client.deleteObjectAsync(location.getTimeIndexKey()),
                location.getTxnIndexKey() != null ? client.deleteObjectAsync(location.getTxnIndexKey()) : CompletableFuture.completedFuture(null)
        );
    }

    /**
     * Shuts down the remote storage manager.
     */
    public void shutdown() {
        uploadExecutor.shutdown();
        downloadExecutor.shutdown();
        client.close();
    }

    private CompletableFuture<Void> uploadDirect(String key, byte[] data) {
        return client.putObjectAsync(key, data);
    }

    private CompletableFuture<Void> uploadMultipart(String key, byte[] data) {
        return client.initiateMultipartUpload(key).thenCompose(uploadId -> {
            int partCount = (int) Math.ceil((double) data.length / MULTIPART_SIZE);
            List<CompletableFuture<String>> partFutures = new ArrayList<>(partCount);

            for (int i = 0; i < partCount; i++) {
                int start = i * MULTIPART_SIZE;
                int end = Math.min(start + MULTIPART_SIZE, data.length);
                byte[] partData = new byte[end - start];
                System.arraycopy(data, start, partData, 0, partData.length);

                int partNumber = i + 1;
                CompletableFuture<String> partFuture = client.uploadPart(key, uploadId, partNumber, partData);
                partFutures.add(partFuture);
            }

            return CompletableFuture.allOf(partFutures.toArray(new CompletableFuture[0]))
                    .thenCompose(v -> {
                        String[] etags = partFutures.stream()
                                .map(CompletableFuture::join)
                                .toArray(String[]::new);
                        return client.completeMultipartUpload(key, uploadId, etags);
                    });
        });
    }

    private CompletableFuture<Void> uploadIndex(String key, LogSegment segment) {
        // Simplified implementation - would read and upload actual index data
        return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> uploadTimeIndex(String key, LogSegment segment) {
        // Simplified implementation - would read and upload actual time index data
        return CompletableFuture.completedFuture(null);
    }

    private CompletableFuture<Void> uploadTxnIndex(String key, LogSegment segment) {
        // Simplified implementation - would read and upload actual transaction index data
        return CompletableFuture.completedFuture(null);
    }

    private byte[] readSegmentData(LogSegment segment) throws IOException {
        // Simplified implementation - would read actual segment data
        return new byte[0];
    }

    private byte[] compress(byte[] data) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(baos)) {
            gzip.write(data);
        }
        return baos.toByteArray();
    }

    private byte[] decompress(byte[] data) throws IOException {
        // Simplified implementation - would decompress using GZIP
        return data;
    }

    private Records reconstructRecords(byte[] data, byte[] index, byte[] timeIndex) {
        // Simplified implementation - would reconstruct FileRecords from data and indexes
        ByteBuffer buffer = ByteBuffer.wrap(data);
        return new FileRecords(null, null, 0, Integer.MAX_VALUE, false);
    }

    private String generateObjectKey(TopicPartition tp, long baseOffset, String suffix) {
        return String.format("%s/%s/%d/%020d.%s",
                bucket,
                tp.topic(),
                tp.partition(),
                baseOffset,
                suffix);
    }
}
