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

/**
 * Configuration for disaggregated log.
 */
public class DisaggregatedLogConfig {
    // Default values from RFC
    private static final long DEFAULT_SEGMENT_SIZE = 1024 * 1024 * 1024; // 1GB
    private static final long DEFAULT_CACHE_SIZE = 100L * 1024 * 1024 * 1024; // 100GB
    private static final long DEFAULT_LOCAL_RETENTION_MS = 60_000; // 1 minute
    private static final long DEFAULT_REMOTE_RETENTION_MS = 7L * 24 * 60 * 60 * 1000; // 7 days
    private static final int DEFAULT_PREFETCH_SEGMENTS = 3;
    private static final boolean DEFAULT_PREFETCH_ENABLED = true;
    private static final boolean DEFAULT_COMPRESSION_ENABLED = true;
    private static final int DEFAULT_UPLOAD_THREADS = 10;
    private static final int DEFAULT_DOWNLOAD_THREADS = 20;

    private final long segmentSize;
    private final long cacheSize;
    private final long localRetentionMs;
    private final long remoteRetentionMs;
    private final int prefetchSegments;
    private final boolean prefetchEnabled;
    private final boolean compressionEnabled;
    private final int uploadThreads;
    private final int downloadThreads;
    private final String storageBucket;
    private final StorageMode storageMode;

    public enum StorageMode {
        /**
         * Hybrid mode - uses both local and remote storage.
         * Local segments are deleted after uploading to remote.
         */
        HYBRID,

        /**
         * Cache-only mode - local storage is purely a cache.
         * All data is primarily in remote storage.
         */
        CACHE_ONLY,

        /**
         * Full disaggregation - brokers are completely stateless.
         * No persistent local storage.
         */
        DISAGGREGATED
    }

    private DisaggregatedLogConfig(Builder builder) {
        this.segmentSize = builder.segmentSize;
        this.cacheSize = builder.cacheSize;
        this.localRetentionMs = builder.localRetentionMs;
        this.remoteRetentionMs = builder.remoteRetentionMs;
        this.prefetchSegments = builder.prefetchSegments;
        this.prefetchEnabled = builder.prefetchEnabled;
        this.compressionEnabled = builder.compressionEnabled;
        this.uploadThreads = builder.uploadThreads;
        this.downloadThreads = builder.downloadThreads;
        this.storageBucket = builder.storageBucket;
        this.storageMode = builder.storageMode;
    }

    public long getSegmentSize() {
        return segmentSize;
    }

    public long getCacheSize() {
        return cacheSize;
    }

    public long getLocalRetentionMs() {
        return localRetentionMs;
    }

    public long getRemoteRetentionMs() {
        return remoteRetentionMs;
    }

    public int getPrefetchSegments() {
        return prefetchSegments;
    }

    public boolean isPrefetchEnabled() {
        return prefetchEnabled;
    }

    public boolean isCompressionEnabled() {
        return compressionEnabled;
    }

    public int getUploadThreads() {
        return uploadThreads;
    }

    public int getDownloadThreads() {
        return downloadThreads;
    }

    public String getStorageBucket() {
        return storageBucket;
    }

    public StorageMode getStorageMode() {
        return storageMode;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private long segmentSize = DEFAULT_SEGMENT_SIZE;
        private long cacheSize = DEFAULT_CACHE_SIZE;
        private long localRetentionMs = DEFAULT_LOCAL_RETENTION_MS;
        private long remoteRetentionMs = DEFAULT_REMOTE_RETENTION_MS;
        private int prefetchSegments = DEFAULT_PREFETCH_SEGMENTS;
        private boolean prefetchEnabled = DEFAULT_PREFETCH_ENABLED;
        private boolean compressionEnabled = DEFAULT_COMPRESSION_ENABLED;
        private int uploadThreads = DEFAULT_UPLOAD_THREADS;
        private int downloadThreads = DEFAULT_DOWNLOAD_THREADS;
        private String storageBucket;
        private StorageMode storageMode = StorageMode.HYBRID;

        public Builder segmentSize(long segmentSize) {
            this.segmentSize = segmentSize;
            return this;
        }

        public Builder cacheSize(long cacheSize) {
            this.cacheSize = cacheSize;
            return this;
        }

        public Builder localRetentionMs(long localRetentionMs) {
            this.localRetentionMs = localRetentionMs;
            return this;
        }

        public Builder remoteRetentionMs(long remoteRetentionMs) {
            this.remoteRetentionMs = remoteRetentionMs;
            return this;
        }

        public Builder prefetchSegments(int prefetchSegments) {
            this.prefetchSegments = prefetchSegments;
            return this;
        }

        public Builder prefetchEnabled(boolean prefetchEnabled) {
            this.prefetchEnabled = prefetchEnabled;
            return this;
        }

        public Builder compressionEnabled(boolean compressionEnabled) {
            this.compressionEnabled = compressionEnabled;
            return this;
        }

        public Builder uploadThreads(int uploadThreads) {
            this.uploadThreads = uploadThreads;
            return this;
        }

        public Builder downloadThreads(int downloadThreads) {
            this.downloadThreads = downloadThreads;
            return this;
        }

        public Builder storageBucket(String storageBucket) {
            this.storageBucket = storageBucket;
            return this;
        }

        public Builder storageMode(StorageMode storageMode) {
            this.storageMode = storageMode;
            return this;
        }

        public DisaggregatedLogConfig build() {
            if (storageBucket == null || storageBucket.isEmpty()) {
                throw new IllegalArgumentException("storageBucket must be specified");
            }
            return new DisaggregatedLogConfig(this);
        }
    }

    @Override
    public String toString() {
        return "DisaggregatedLogConfig{" +
               "segmentSize=" + segmentSize +
               ", cacheSize=" + cacheSize +
               ", localRetentionMs=" + localRetentionMs +
               ", remoteRetentionMs=" + remoteRetentionMs +
               ", prefetchSegments=" + prefetchSegments +
               ", prefetchEnabled=" + prefetchEnabled +
               ", compressionEnabled=" + compressionEnabled +
               ", uploadThreads=" + uploadThreads +
               ", downloadThreads=" + downloadThreads +
               ", storageBucket='" + storageBucket + '\'' +
               ", storageMode=" + storageMode +
               '}';
    }
}
