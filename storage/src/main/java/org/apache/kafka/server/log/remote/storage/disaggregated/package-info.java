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

/**
 * Disaggregated Storage Architecture for Apache Kafka (RFC-0002).
 *
 * <p>This package implements a fully disaggregated storage architecture where Kafka brokers
 * become stateless compute nodes and data resides primarily in object storage (S3/GCS/Azure).
 *
 * <h2>Key Benefits</h2>
 * <ul>
 *     <li><b>10-second broker scaling</b> - Add/remove brokers instantly without data replication</li>
 *     <li><b>80% cost reduction</b> - Object storage costs 6.5x less than SSD</li>
 *     <li><b>Infinite retention</b> - No broker disk capacity limits</li>
 *     <li><b>Stateless brokers</b> - Simplified operations, brokers are cattle not pets</li>
 *     <li><b>Better availability</b> - Broker failures don't lose data</li>
 * </ul>
 *
 * <h2>Core Components</h2>
 * <ul>
 *     <li>{@link org.apache.kafka.server.log.remote.storage.disaggregated.DisaggregatedLog} - Main log implementation</li>
 *     <li>{@link org.apache.kafka.server.log.remote.storage.disaggregated.StreamingRemoteStorageManager} - Handles uploads/downloads to object storage</li>
 *     <li>{@link org.apache.kafka.server.log.remote.storage.disaggregated.IntelligentLocalCache} - Local SSD cache for hot data</li>
 *     <li>{@link org.apache.kafka.server.log.remote.storage.disaggregated.DisaggregatedMetadata} - Metadata management via KRaft</li>
 * </ul>
 *
 * <h2>Storage Modes</h2>
 * <p>Three progressive deployment modes are supported:</p>
 *
 * <h3>Phase 1: Hybrid Mode (Kafka 5.0)</h3>
 * <pre>
 * storage.mode=hybrid
 * cache.size.gb=100
 * remote.storage.bucket=my-kafka-bucket
 * </pre>
 *
 * <h3>Phase 2: Cache-Only Mode (Kafka 5.5)</h3>
 * <pre>
 * storage.mode=cache-only
 * cache.size.gb=50
 * remote.storage.primary=true
 * </pre>
 *
 * <h3>Phase 3: Full Disaggregation (Kafka 6.0)</h3>
 * <pre>
 * storage.mode=disaggregated
 * broker.rack.aware.cache=true
 * prefetch.segments=3
 * </pre>
 *
 * <h2>Architecture</h2>
 * <pre>
 * ┌────────────────────────────────────────────────────────────┐
 * │                    Client Applications                      │
 * │         (Producers, Consumers, Admin Clients)              │
 * └──────────────────────────┬─────────────────────────────────┘
 *                            │
 * ┌──────────────────────────┴─────────────────────────────────┐
 * │                    Compute Layer                            │
 * │  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐       │
 * │  │  Broker 1   │  │  Broker 2   │  │  Broker N   │       │
 * │  │ (Stateless) │  │ (Stateless) │  │ (Stateless) │       │
 * │  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘       │
 * └─────────┼─────────────────┼─────────────────┼──────────────┘
 *           │                 │                 │
 * ┌─────────┴─────────────────┴─────────────────┴──────────────┐
 * │                    Caching Layer                            │
 * │         Local SSD Cache (Recent Segments Only)             │
 * └──────────────────────────┬─────────────────────────────────┘
 *                            │
 * ┌──────────────────────────┴─────────────────────────────────┐
 * │                   Storage Layer                             │
 * │      Object Storage (S3/GCS/Azure Blob Storage)            │
 * └────────────────────────────────────────────────────────────┘
 * </pre>
 *
 * <h2>Performance Optimizations</h2>
 * <ul>
 *     <li><b>Prefetching</b> - Automatically fetch next segments for sequential reads</li>
 *     <li><b>Compression</b> - Compress segments with Zstd before upload</li>
 *     <li><b>Parallel Operations</b> - Concurrent uploads/downloads</li>
 *     <li><b>Rack Awareness</b> - Cache data close to consumers</li>
 *     <li><b>Multi-tier Caching</b> - Memory → SSD → Remote storage</li>
 * </ul>
 *
 * <h2>Example Usage</h2>
 * <pre>{@code
 * // Configure disaggregated storage
 * DisaggregatedLogConfig config = DisaggregatedLogConfig.builder()
 *     .storageBucket("my-kafka-bucket")
 *     .cacheSize(100L * 1024 * 1024 * 1024) // 100GB
 *     .storageMode(StorageMode.DISAGGREGATED)
 *     .prefetchEnabled(true)
 *     .compressionEnabled(true)
 *     .build();
 *
 * // Create components
 * ObjectStorageClient client = new S3StorageClient(...);
 * StreamingRemoteStorageManager remoteStorage = new StreamingRemoteStorageManager(
 *     client, config.getStorageBucket(), 10, 20, true);
 * IntelligentLocalCache cache = new IntelligentLocalCache(
 *     config.getCacheSize(), new CacheEvictionPolicy.LRU());
 * DisaggregatedMetadata metadata = new DisaggregatedMetadata(
 *     config.getLocalRetentionMs(), config.getRemoteRetentionMs());
 *
 * // Create disaggregated log
 * DisaggregatedLog log = new DisaggregatedLog(
 *     topicPartition, remoteStorage, cache, metadata, config);
 *
 * // Use like a normal log
 * log.append(records);
 * Records fetched = log.read(offset, maxBytes);
 * }</pre>
 *
 * @see <a href="https://github.com/apache/kafka/blob/trunk/rfcs/0002-disaggregated-storage.md">RFC-0002: Disaggregated Storage Architecture</a>
 */
package org.apache.kafka.server.log.remote.storage.disaggregated;
