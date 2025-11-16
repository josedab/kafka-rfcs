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
 * Adaptive compression with ML-based dictionary training for Apache Kafka.
 *
 * <p>This package provides an implementation of RFC-0009: Adaptive Compression with ML Dictionary Training.
 *
 * <h2>Features</h2>
 * <ul>
 *   <li>ML-based pattern detection for optimal compression strategies</li>
 *   <li>Automatic dictionary training using Zstandard</li>
 *   <li>Hardware acceleration support (Intel QAT, NVIDIA GPU)</li>
 *   <li>Adaptive retraining based on compression performance</li>
 *   <li>Per-topic dictionary management and versioning</li>
 * </ul>
 *
 * <h2>Core Components</h2>
 * <ul>
 *   <li>{@link org.apache.kafka.common.compress.adaptive.AdaptiveCompressionEngine} - Main compression engine</li>
 *   <li>{@link org.apache.kafka.common.compress.adaptive.MLDictionaryTrainer} - Dictionary training</li>
 *   <li>{@link org.apache.kafka.common.compress.adaptive.PatternAnalyzer} - Data pattern detection</li>
 *   <li>{@link org.apache.kafka.common.compress.adaptive.CompressionAccelerator} - Hardware acceleration</li>
 *   <li>{@link org.apache.kafka.common.compress.adaptive.DictionaryManager} - Dictionary lifecycle management</li>
 * </ul>
 *
 * <h2>Usage Example</h2>
 * <pre>{@code
 * // Create compression engine
 * AdaptiveCompressionEngine engine = new AdaptiveCompressionEngine();
 *
 * // Compress data
 * byte[] data = ...;
 * CompressedData compressed = engine.compress("my-topic", data);
 *
 * // Decompress data
 * byte[] decompressed = engine.decompress(
 *     compressed.getData(),
 *     compressed.getDictionaryId(),
 *     data.length
 * );
 * }</pre>
 *
 * @see <a href="https://github.com/apache/kafka/rfcs/0009-adaptive-compression-ml.md">RFC-0009</a>
 */
package org.apache.kafka.common.compress.adaptive;
