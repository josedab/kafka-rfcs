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

import com.github.luben.zstd.Zstd;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Main engine for adaptive compression using ML-trained dictionaries.
 */
public class AdaptiveCompressionEngine {

    private static final Logger log = LoggerFactory.getLogger(AdaptiveCompressionEngine.class);
    private static final long DICTIONARY_EXPIRATION_MS = TimeUnit.DAYS.toMillis(7); // 7 days
    private static final int MIN_SAMPLES_FOR_TRAINING = 100;
    private static final int DEFAULT_COMPRESSION_LEVEL = 3;
    private static final String COMPRESSION_TYPE = "ZSTD_ADAPTIVE";

    private final Map<String, DictionaryEntry> dictionaryCache = new ConcurrentHashMap<>();
    private final MLDictionaryTrainer trainer;
    private final CompressionMetrics metrics;
    private final SampleCollector sampleCollector;
    private final ExecutorService trainingExecutor;
    private final DictionaryStorage storage;

    public AdaptiveCompressionEngine() {
        this(new DictionaryStorage());
    }

    public AdaptiveCompressionEngine(DictionaryStorage storage) {
        this.trainer = new MLDictionaryTrainer();
        this.metrics = new CompressionMetrics();
        this.sampleCollector = new SampleCollector();
        this.trainingExecutor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "adaptive-compression-trainer");
            t.setDaemon(true);
            return t;
        });
        this.storage = storage;
    }

    /**
     * Compress data with adaptive compression.
     */
    public CompressedData compress(String topic, byte[] data) {
        // Get or train dictionary for topic
        DictionaryEntry dict = getDictionary(topic);

        // Collect sample for future training
        sampleCollector.addSample(topic, ByteBuffer.wrap(data));

        // Check if dictionary needs retraining
        if (shouldRetrain(topic, dict, data)) {
            scheduleRetraining(topic);
        }

        // Compress with dictionary
        byte[] compressed;
        String dictId = null;

        if (dict != null && dict.isValid()) {
            try {
                compressed = Zstd.compress(data, dict.getDictionary(), DEFAULT_COMPRESSION_LEVEL);
                dictId = dict.getId();
            } catch (Exception e) {
                log.warn("Dictionary compression failed for topic {}, falling back to standard compression", topic, e);
                compressed = Zstd.compress(data, DEFAULT_COMPRESSION_LEVEL);
            }
        } else {
            // No dictionary yet, use standard compression
            compressed = Zstd.compress(data, DEFAULT_COMPRESSION_LEVEL);
        }

        // Update metrics
        metrics.recordCompression(topic, data.length, compressed.length);

        return new CompressedData(compressed, dictId, COMPRESSION_TYPE);
    }

    /**
     * Decompress data.
     */
    public byte[] decompress(byte[] compressedData, String dictionaryId, int originalSize) {
        DictionaryEntry dict = null;

        if (dictionaryId != null) {
            // Try to find dictionary by ID
            dict = findDictionaryById(dictionaryId);
        }

        try {
            if (dict != null && dict.isValid()) {
                return Zstd.decompress(compressedData, originalSize, dict.getDictionary());
            } else {
                return Zstd.decompress(compressedData, originalSize);
            }
        } catch (Exception e) {
            log.error("Decompression failed for dictionary ID: {}", dictionaryId, e);
            throw new RuntimeException("Decompression failed", e);
        }
    }

    private DictionaryEntry getDictionary(String topic) {
        DictionaryEntry dict = dictionaryCache.get(topic);

        if (dict == null || dict.isExpired()) {
            // Load from persistent storage
            dict = storage.load(topic);
            if (dict == null) {
                // No dictionary yet, will be trained when enough samples collected
                if (sampleCollector.hasEnoughSamples(topic, MIN_SAMPLES_FOR_TRAINING)) {
                    scheduleRetraining(topic);
                }
            } else {
                dictionaryCache.put(topic, dict);
            }
        }

        return dict;
    }

    private DictionaryEntry findDictionaryById(String dictionaryId) {
        // Search cache for dictionary by ID
        for (DictionaryEntry entry : dictionaryCache.values()) {
            if (dictionaryId.equals(entry.getId())) {
                return entry;
            }
        }
        // Try loading from storage
        return storage.loadById(dictionaryId);
    }

    private boolean shouldRetrain(String topic, DictionaryEntry dict, byte[] data) {
        if (dict == null) {
            // Check if we have enough samples
            return sampleCollector.hasEnoughSamples(topic, MIN_SAMPLES_FOR_TRAINING);
        }

        // Check compression ratio degradation
        double currentRatio = calculateCompressionRatio(dict, data);
        double expectedRatio = dict.getExpectedRatio();

        if (currentRatio < expectedRatio * 0.8) {
            // 20% degradation triggers retraining
            log.info("Compression ratio degraded for topic {}: current={}, expected={}",
                    topic, currentRatio, expectedRatio);
            return true;
        }

        // Check time since last training
        long daysSinceTraining =
            TimeUnit.MILLISECONDS.toDays(
                System.currentTimeMillis() - dict.getTrainedAt()
            );

        if (daysSinceTraining > 7) {
            log.info("Dictionary for topic {} is {} days old, scheduling retraining",
                    topic, daysSinceTraining);
            return true;
        }

        return false;
    }

    private double calculateCompressionRatio(DictionaryEntry dict, byte[] data) {
        try {
            byte[] compressed = Zstd.compress(data, dict.getDictionary(), DEFAULT_COMPRESSION_LEVEL);
            return (double) data.length / compressed.length;
        } catch (Exception e) {
            log.warn("Failed to calculate compression ratio", e);
            return 1.0;
        }
    }

    private void scheduleRetraining(String topic) {
        trainingExecutor.submit(() -> {
            try {
                log.info("Starting dictionary training for topic: {}", topic);

                List<ByteBuffer> samples = sampleCollector.getSamples(topic);
                if (samples.isEmpty() || samples.size() < MIN_SAMPLES_FOR_TRAINING) {
                    log.warn("Not enough samples for training topic {}: {}", topic, samples.size());
                    return;
                }

                // Train dictionary
                TrainedDictionary trained = trainer.trainDictionary(topic, new ArrayList<>(samples));

                // Create cache entry
                DictionaryEntry entry = new DictionaryEntry(
                    trained.getId(),
                    trained.getDictionary(),
                    trained.getStats().getCompressionRatio(),
                    trained.getTrainedAt(),
                    DICTIONARY_EXPIRATION_MS
                );

                // Update cache
                dictionaryCache.put(topic, entry);

                // Persist to storage
                storage.save(topic, entry);

                log.info("Dictionary training completed for topic: {}, ratio: {}",
                        topic, trained.getStats().getCompressionRatio());

            } catch (Exception e) {
                log.error("Dictionary training failed for topic: {}", topic, e);
            }
        });
    }

    /**
     * Shutdown the engine.
     */
    public void shutdown() {
        trainingExecutor.shutdown();
        try {
            if (!trainingExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
                trainingExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            trainingExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Get compression metrics.
     */
    public CompressionMetrics getMetrics() {
        return metrics;
    }
}
