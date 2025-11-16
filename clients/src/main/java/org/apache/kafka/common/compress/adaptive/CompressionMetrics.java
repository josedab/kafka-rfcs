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

package org.apache.kafka.common.compress.adaptive;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tracks compression metrics for adaptive compression.
 */
public class CompressionMetrics {

    private static final Logger log = LoggerFactory.getLogger(CompressionMetrics.class);

    private final Map<String, TopicMetrics> metricsByTopic = new ConcurrentHashMap<>();

    public void recordCompression(String topic, long uncompressedSize, long compressedSize) {
        metricsByTopic.computeIfAbsent(topic, k -> new TopicMetrics())
            .record(uncompressedSize, compressedSize);
    }

    public double getCompressionRatio(String topic) {
        TopicMetrics metrics = metricsByTopic.get(topic);
        return metrics != null ? metrics.getCompressionRatio() : 1.0;
    }

    public void logMetrics() {
        metricsByTopic.forEach((topic, metrics) -> {
            log.info("Topic: {}, Compression Ratio: {}, Total Uncompressed: {} bytes, Total Compressed: {} bytes",
                    topic, metrics.getCompressionRatio(),
                    metrics.totalUncompressed.get(), metrics.totalCompressed.get());
        });
    }

    private static class TopicMetrics {
        private final AtomicLong totalUncompressed = new AtomicLong(0);
        private final AtomicLong totalCompressed = new AtomicLong(0);

        void record(long uncompressed, long compressed) {
            totalUncompressed.addAndGet(uncompressed);
            totalCompressed.addAndGet(compressed);
        }

        double getCompressionRatio() {
            long uncompressed = totalUncompressed.get();
            long compressed = totalCompressed.get();
            return compressed > 0 ? (double) uncompressed / compressed : 1.0;
        }
    }
}
