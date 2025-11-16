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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Collects samples for dictionary training.
 */
public class SampleCollector {

    private final Map<String, List<ByteBuffer>> samples = new ConcurrentHashMap<>();
    private final int maxSamplesPerTopic;
    private final int maxSampleSize;

    public SampleCollector() {
        this(1000, 64 * 1024); // 1000 samples, 64KB max each
    }

    public SampleCollector(int maxSamplesPerTopic, int maxSampleSize) {
        this.maxSamplesPerTopic = maxSamplesPerTopic;
        this.maxSampleSize = maxSampleSize;
    }

    /**
     * Add a sample for a topic.
     */
    public void addSample(String topic, ByteBuffer data) {
        if (data.remaining() > maxSampleSize) {
            // Truncate large samples
            ByteBuffer truncated = data.duplicate();
            truncated.limit(truncated.position() + maxSampleSize);
            data = truncated;
        }

        samples.computeIfAbsent(topic, k -> new ArrayList<>()).add(data.duplicate());

        // Limit number of samples
        List<ByteBuffer> topicSamples = samples.get(topic);
        if (topicSamples.size() > maxSamplesPerTopic) {
            topicSamples.remove(0); // Remove oldest
        }
    }

    /**
     * Get collected samples for a topic.
     */
    public List<ByteBuffer> getSamples(String topic) {
        return samples.getOrDefault(topic, new ArrayList<>());
    }

    /**
     * Check if enough samples have been collected.
     */
    public boolean hasEnoughSamples(String topic, int minSamples) {
        List<ByteBuffer> topicSamples = samples.get(topic);
        return topicSamples != null && topicSamples.size() >= minSamples;
    }

    /**
     * Clear samples for a topic.
     */
    public void clearSamples(String topic) {
        samples.remove(topic);
    }
}
