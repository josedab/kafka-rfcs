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

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

import static org.apache.kafka.common.config.ConfigDef.Importance;
import static org.apache.kafka.common.config.ConfigDef.Range;
import static org.apache.kafka.common.config.ConfigDef.Type;

/**
 * Configuration for disaggregated storage.
 * This provides the Kafka server configurations for enabling and tuning disaggregated storage.
 */
public class DisaggregatedStorageConfig extends AbstractConfig {

    // Configuration property names
    public static final String STORAGE_MODE_CONFIG = "storage.mode";
    public static final String CACHE_SIZE_GB_CONFIG = "cache.size.gb";
    public static final String REMOTE_STORAGE_BUCKET_CONFIG = "remote.storage.bucket";
    public static final String REMOTE_STORAGE_ENDPOINT_CONFIG = "remote.storage.endpoint";
    public static final String REMOTE_STORAGE_REGION_CONFIG = "remote.storage.region";
    public static final String PREFETCH_SEGMENTS_CONFIG = "prefetch.segments";
    public static final String PREFETCH_ENABLED_CONFIG = "prefetch.enabled";
    public static final String COMPRESSION_ENABLED_CONFIG = "compression.enabled";
    public static final String UPLOAD_THREADS_CONFIG = "upload.threads";
    public static final String DOWNLOAD_THREADS_CONFIG = "download.threads";
    public static final String BROKER_RACK_AWARE_CACHE_CONFIG = "broker.rack.aware.cache";

    // Documentation strings
    private static final String STORAGE_MODE_DOC =
            "Storage mode for disaggregated storage. Options: hybrid, cache-only, disaggregated. " +
            "See RFC-0002 for details on each mode.";
    private static final String CACHE_SIZE_GB_DOC =
            "Local cache size in gigabytes for storing recent segments.";
    private static final String REMOTE_STORAGE_BUCKET_DOC =
            "S3/GCS/Azure bucket name for remote storage.";
    private static final String REMOTE_STORAGE_ENDPOINT_DOC =
            "Endpoint URL for object storage (e.g., s3.amazonaws.com).";
    private static final String REMOTE_STORAGE_REGION_DOC =
            "Region for object storage (e.g., us-east-1).";
    private static final String PREFETCH_SEGMENTS_DOC =
            "Number of adjacent segments to prefetch for sequential reads.";
    private static final String PREFETCH_ENABLED_DOC =
            "Enable prefetching of adjacent segments.";
    private static final String COMPRESSION_ENABLED_DOC =
            "Enable compression before uploading segments to remote storage.";
    private static final String UPLOAD_THREADS_DOC =
            "Number of threads for uploading segments to remote storage.";
    private static final String DOWNLOAD_THREADS_DOC =
            "Number of threads for downloading segments from remote storage.";
    private static final String BROKER_RACK_AWARE_CACHE_DOC =
            "Enable rack-aware caching to cache data close to consumers.";

    // Default values
    private static final String DEFAULT_STORAGE_MODE = "hybrid";
    private static final int DEFAULT_CACHE_SIZE_GB = 100;
    private static final int DEFAULT_PREFETCH_SEGMENTS = 3;
    private static final boolean DEFAULT_PREFETCH_ENABLED = true;
    private static final boolean DEFAULT_COMPRESSION_ENABLED = true;
    private static final int DEFAULT_UPLOAD_THREADS = 10;
    private static final int DEFAULT_DOWNLOAD_THREADS = 20;
    private static final boolean DEFAULT_BROKER_RACK_AWARE_CACHE = false;

    public static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(STORAGE_MODE_CONFIG,
                    Type.STRING,
                    DEFAULT_STORAGE_MODE,
                    ConfigDef.ValidString.in("hybrid", "cache-only", "disaggregated"),
                    Importance.HIGH,
                    STORAGE_MODE_DOC)
            .define(CACHE_SIZE_GB_CONFIG,
                    Type.INT,
                    DEFAULT_CACHE_SIZE_GB,
                    Range.atLeast(1),
                    Importance.HIGH,
                    CACHE_SIZE_GB_DOC)
            .define(REMOTE_STORAGE_BUCKET_CONFIG,
                    Type.STRING,
                    null,
                    Importance.HIGH,
                    REMOTE_STORAGE_BUCKET_DOC)
            .define(REMOTE_STORAGE_ENDPOINT_CONFIG,
                    Type.STRING,
                    null,
                    Importance.MEDIUM,
                    REMOTE_STORAGE_ENDPOINT_DOC)
            .define(REMOTE_STORAGE_REGION_CONFIG,
                    Type.STRING,
                    "us-east-1",
                    Importance.MEDIUM,
                    REMOTE_STORAGE_REGION_DOC)
            .define(PREFETCH_SEGMENTS_CONFIG,
                    Type.INT,
                    DEFAULT_PREFETCH_SEGMENTS,
                    Range.atLeast(0),
                    Importance.MEDIUM,
                    PREFETCH_SEGMENTS_DOC)
            .define(PREFETCH_ENABLED_CONFIG,
                    Type.BOOLEAN,
                    DEFAULT_PREFETCH_ENABLED,
                    Importance.MEDIUM,
                    PREFETCH_ENABLED_DOC)
            .define(COMPRESSION_ENABLED_CONFIG,
                    Type.BOOLEAN,
                    DEFAULT_COMPRESSION_ENABLED,
                    Importance.MEDIUM,
                    COMPRESSION_ENABLED_DOC)
            .define(UPLOAD_THREADS_CONFIG,
                    Type.INT,
                    DEFAULT_UPLOAD_THREADS,
                    Range.between(1, 100),
                    Importance.MEDIUM,
                    UPLOAD_THREADS_DOC)
            .define(DOWNLOAD_THREADS_CONFIG,
                    Type.INT,
                    DEFAULT_DOWNLOAD_THREADS,
                    Range.between(1, 100),
                    Importance.MEDIUM,
                    DOWNLOAD_THREADS_DOC)
            .define(BROKER_RACK_AWARE_CACHE_CONFIG,
                    Type.BOOLEAN,
                    DEFAULT_BROKER_RACK_AWARE_CACHE,
                    Importance.LOW,
                    BROKER_RACK_AWARE_CACHE_DOC);

    public DisaggregatedStorageConfig(Map<?, ?> originals) {
        super(CONFIG_DEF, originals);
    }

    public String getStorageMode() {
        return getString(STORAGE_MODE_CONFIG);
    }

    public int getCacheSizeGb() {
        return getInt(CACHE_SIZE_GB_CONFIG);
    }

    public String getRemoteStorageBucket() {
        return getString(REMOTE_STORAGE_BUCKET_CONFIG);
    }

    public String getRemoteStorageEndpoint() {
        return getString(REMOTE_STORAGE_ENDPOINT_CONFIG);
    }

    public String getRemoteStorageRegion() {
        return getString(REMOTE_STORAGE_REGION_CONFIG);
    }

    public int getPrefetchSegments() {
        return getInt(PREFETCH_SEGMENTS_CONFIG);
    }

    public boolean isPrefetchEnabled() {
        return getBoolean(PREFETCH_ENABLED_CONFIG);
    }

    public boolean isCompressionEnabled() {
        return getBoolean(COMPRESSION_ENABLED_CONFIG);
    }

    public int getUploadThreads() {
        return getInt(UPLOAD_THREADS_CONFIG);
    }

    public int getDownloadThreads() {
        return getInt(DOWNLOAD_THREADS_CONFIG);
    }

    public boolean isBrokerRackAwareCache() {
        return getBoolean(BROKER_RACK_AWARE_CACHE_CONFIG);
    }
}
