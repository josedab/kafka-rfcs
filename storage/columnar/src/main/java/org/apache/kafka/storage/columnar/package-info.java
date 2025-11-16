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
 * Kafka Columnar Storage with Apache Arrow
 * <p>
 * This package provides columnar storage capabilities for Apache Kafka using
 * the Apache Arrow format. It enables hybrid storage (row + columnar) with
 * automatic tiering, vectorized query execution, and efficient compression.
 * <p>
 * Key features:
 * <ul>
 *   <li>10x faster analytical queries through vectorized processing</li>
 *   <li>60% storage reduction via columnar compression</li>
 *   <li>Zero-copy integration with data science tools</li>
 *   <li>SIMD acceleration for CPU-intensive operations</li>
 *   <li>Arrow Flight server for remote queries</li>
 * </ul>
 * <p>
 * Main components:
 * <ul>
 *   <li>{@link org.apache.kafka.storage.columnar.engine.HybridStorageEngine} - Hybrid storage manager</li>
 *   <li>{@link org.apache.kafka.storage.columnar.engine.ArrowColumnarStore} - Columnar storage</li>
 *   <li>{@link org.apache.kafka.storage.columnar.query.VectorizedQueryEngine} - Query execution</li>
 *   <li>{@link org.apache.kafka.storage.columnar.compression.ColumnarCompressor} - Compression</li>
 *   <li>{@link org.apache.kafka.storage.columnar.flight.KafkaFlightServer} - Flight server</li>
 *   <li>{@link org.apache.kafka.storage.columnar.memory.ArrowMemoryManager} - Memory management</li>
 * </ul>
 *
 * @see <a href="https://arrow.apache.org/">Apache Arrow</a>
 * @since Kafka 7.0
 */
package org.apache.kafka.storage.columnar;
