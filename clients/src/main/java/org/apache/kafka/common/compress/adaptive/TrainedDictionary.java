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

import java.util.Objects;

/**
 * Represents a trained compression dictionary for a specific topic and data pattern.
 */
public class TrainedDictionary {

    private final String topic;
    private final byte[] dictionary;
    private final DataPattern pattern;
    private final CompressionStats stats;
    private final long trainedAt;
    private int version;
    private String id;

    public TrainedDictionary(String topic, byte[] dictionary, DataPattern pattern,
                           CompressionStats stats, long trainedAt) {
        this.topic = topic;
        this.dictionary = dictionary;
        this.pattern = pattern;
        this.stats = stats;
        this.trainedAt = trainedAt;
        this.id = generateId(topic, trainedAt);
    }

    private String generateId(String topic, long timestamp) {
        return topic + "-" + timestamp;
    }

    public String getTopic() {
        return topic;
    }

    public byte[] getDictionary() {
        return dictionary;
    }

    public DataPattern getPattern() {
        return pattern;
    }

    public CompressionStats getStats() {
        return stats;
    }

    public long getTrainedAt() {
        return trainedAt;
    }

    public int getVersion() {
        return version;
    }

    public void setVersion(int version) {
        this.version = version;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TrainedDictionary that = (TrainedDictionary) o;
        return trainedAt == that.trainedAt &&
               version == that.version &&
               Objects.equals(topic, that.topic) &&
               Objects.equals(id, that.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, trainedAt, version, id);
    }
}
