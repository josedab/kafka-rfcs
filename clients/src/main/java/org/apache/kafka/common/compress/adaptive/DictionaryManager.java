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
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manages dictionary versioning, storage, and distribution.
 * In a full Kafka implementation, this would integrate with KRaft metadata log
 * for distributed dictionary management across brokers.
 */
public class DictionaryManager {

    private static final Logger log = LoggerFactory.getLogger(DictionaryManager.class);

    private final DictionaryStorage storage;
    private final Map<String, AtomicInteger> versionCounters = new ConcurrentHashMap<>();

    public DictionaryManager(DictionaryStorage storage) {
        this.storage = storage;
    }

    /**
     * Publish a trained dictionary.
     */
    public void publishDictionary(TrainedDictionary dict) {
        // Version the dictionary
        int version = getNextVersion(dict.getTopic());
        dict.setVersion(version);

        String dictId = dict.getTopic() + "-v" + version + "-" + dict.getTrainedAt();
        dict.setId(dictId);

        log.info("Publishing dictionary for topic: {}, version: {}, id: {}",
                dict.getTopic(), version, dictId);

        // Create dictionary entry
        DictionaryEntry entry = new DictionaryEntry(
            dictId,
            dict.getDictionary(),
            dict.getStats().getCompressionRatio(),
            dict.getTrainedAt(),
            7 * 24 * 60 * 60 * 1000L // 7 days expiration
        );

        // Store in persistent storage
        storage.save(dict.getTopic(), entry);

        // In a full implementation, this would:
        // 1. Append to KRaft metadata log
        // 2. Distribute to all brokers
        // 3. Notify clients of new dictionary availability

        log.info("Dictionary published successfully for topic: {}", dict.getTopic());
    }

    /**
     * Get the latest dictionary for a topic.
     */
    public DictionaryEntry getLatestDictionary(String topic) {
        return storage.load(topic);
    }

    /**
     * Get a specific dictionary by ID.
     */
    public DictionaryEntry getDictionary(String dictionaryId) {
        return storage.loadById(dictionaryId);
    }

    /**
     * Delete a dictionary for a topic.
     */
    public void deleteDictionary(String topic) {
        storage.delete(topic);
        versionCounters.remove(topic);
        log.info("Deleted dictionary for topic: {}", topic);
    }

    private int getNextVersion(String topic) {
        return versionCounters.computeIfAbsent(topic, k -> new AtomicInteger(0))
            .incrementAndGet();
    }

    /**
     * Dictionary distributor for multi-broker environments.
     * In production, this would handle distribution across cluster.
     */
    public static class DictionaryDistributor {

        private static final Logger log = LoggerFactory.getLogger(DictionaryDistributor.class);

        /**
         * Distribute dictionary to all brokers in the cluster.
         * This is a placeholder for production implementation.
         */
        public void distribute(TrainedDictionary dict) {
            log.info("Distributing dictionary for topic: {} to cluster", dict.getTopic());

            // In production, this would:
            // 1. Package dictionary with metadata
            // 2. Send to all brokers via internal RPC
            // 3. Wait for acknowledgments
            // 4. Handle failures and retries

            // For now, just log
            log.debug("Dictionary distribution completed for topic: {}", dict.getTopic());
        }
    }

    /**
     * Dictionary record for metadata log.
     * In production, this would be serialized to KRaft log.
     */
    public static class DictionaryRecord {
        private final String topic;
        private final int version;
        private final byte[] dictionary;
        private final CompressionStats stats;
        private final long trainedAt;

        public DictionaryRecord(String topic, int version, byte[] dictionary,
                              CompressionStats stats, long trainedAt) {
            this.topic = topic;
            this.version = version;
            this.dictionary = dictionary;
            this.stats = stats;
            this.trainedAt = trainedAt;
        }

        public String getTopic() {
            return topic;
        }

        public int getVersion() {
            return version;
        }

        public byte[] getDictionary() {
            return dictionary;
        }

        public CompressionStats getStats() {
            return stats;
        }

        public long getTrainedAt() {
            return trainedAt;
        }
    }
}
