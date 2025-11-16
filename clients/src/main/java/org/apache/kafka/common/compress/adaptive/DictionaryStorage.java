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

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Persistent storage for compression dictionaries.
 * This is a simple file-based implementation for demonstration.
 * Production implementation would use a more robust storage mechanism.
 */
public class DictionaryStorage {

    private static final Logger log = LoggerFactory.getLogger(DictionaryStorage.class);
    private static final String STORAGE_DIR = System.getProperty("kafka.adaptive.compression.dict.dir",
                                                                 "/tmp/kafka-dictionaries");

    private final Path storageDir;
    private final Map<String, DictionaryEntry> cache = new ConcurrentHashMap<>();

    public DictionaryStorage() {
        this.storageDir = Paths.get(STORAGE_DIR);
        initializeStorage();
    }

    public DictionaryStorage(String storagePath) {
        this.storageDir = Paths.get(storagePath);
        initializeStorage();
    }

    private void initializeStorage() {
        try {
            Files.createDirectories(storageDir);
            log.info("Dictionary storage initialized at: {}", storageDir);
        } catch (IOException e) {
            log.error("Failed to initialize dictionary storage", e);
        }
    }

    /**
     * Save a dictionary entry.
     */
    public void save(String topic, DictionaryEntry entry) {
        try {
            Path dictFile = storageDir.resolve(sanitizeTopicName(topic) + ".dict");
            Files.write(dictFile, entry.getDictionary());
            cache.put(topic, entry);
            log.debug("Saved dictionary for topic: {} to {}", topic, dictFile);
        } catch (IOException e) {
            log.error("Failed to save dictionary for topic: {}", topic, e);
        }
    }

    /**
     * Load a dictionary entry.
     */
    public DictionaryEntry load(String topic) {
        // Check cache first
        DictionaryEntry cached = cache.get(topic);
        if (cached != null && !cached.isExpired()) {
            return cached;
        }

        // Load from disk
        try {
            Path dictFile = storageDir.resolve(sanitizeTopicName(topic) + ".dict");
            if (Files.exists(dictFile)) {
                byte[] dictionary = Files.readAllBytes(dictFile);
                long trainedAt = Files.getLastModifiedTime(dictFile).toMillis();

                DictionaryEntry entry = new DictionaryEntry(
                    topic + "-" + trainedAt,
                    dictionary,
                    2.0, // Default expected ratio
                    trainedAt,
                    TimeUnit.DAYS.toMillis(7)
                );

                cache.put(topic, entry);
                log.debug("Loaded dictionary for topic: {} from {}", topic, dictFile);
                return entry;
            }
        } catch (IOException e) {
            log.error("Failed to load dictionary for topic: {}", topic, e);
        }

        return null;
    }

    /**
     * Load a dictionary by ID.
     */
    public DictionaryEntry loadById(String dictionaryId) {
        // Extract topic from ID (format: topic-timestamp)
        String topic = dictionaryId.substring(0, dictionaryId.lastIndexOf('-'));
        return load(topic);
    }

    /**
     * Delete a dictionary entry.
     */
    public void delete(String topic) {
        try {
            Path dictFile = storageDir.resolve(sanitizeTopicName(topic) + ".dict");
            Files.deleteIfExists(dictFile);
            cache.remove(topic);
            log.debug("Deleted dictionary for topic: {}", topic);
        } catch (IOException e) {
            log.error("Failed to delete dictionary for topic: {}", topic, e);
        }
    }

    private String sanitizeTopicName(String topic) {
        // Replace special characters that aren't filesystem-safe
        return topic.replaceAll("[^a-zA-Z0-9.-]", "_");
    }
}
