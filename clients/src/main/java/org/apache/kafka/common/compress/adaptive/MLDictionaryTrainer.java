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
import com.github.luben.zstd.ZstdDictTrainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * ML-based dictionary trainer for adaptive compression.
 * Trains Zstandard dictionaries based on data patterns.
 */
public class MLDictionaryTrainer {

    private static final Logger log = LoggerFactory.getLogger(MLDictionaryTrainer.class);

    private final PatternAnalyzer patternAnalyzer;
    private final SampleCollector sampleCollector;

    public MLDictionaryTrainer() {
        this.patternAnalyzer = new PatternAnalyzer();
        this.sampleCollector = new SampleCollector();
    }

    /**
     * Train a dictionary for the given topic using provided samples.
     */
    public TrainedDictionary trainDictionary(String topic, List<ByteBuffer> samples) {
        if (samples == null || samples.isEmpty()) {
            throw new IllegalArgumentException("Cannot train dictionary with empty samples");
        }

        log.info("Training dictionary for topic: {} with {} samples", topic, samples.size());

        // Analyze data patterns
        DataPattern pattern = patternAnalyzer.analyze(samples);
        log.debug("Detected pattern: {}", pattern);

        // Select training strategy based on pattern
        TrainingStrategy strategy = selectStrategy(pattern);

        // Prepare training data
        byte[][] trainingData = prepareTrainingData(samples, strategy);

        // Train dictionary
        byte[] dictionary = trainDictionaryInternal(trainingData, strategy);

        // Validate dictionary performance
        CompressionStats stats = validateDictionary(dictionary, samples);

        TrainedDictionary result = new TrainedDictionary(
            topic,
            dictionary,
            pattern,
            stats,
            System.currentTimeMillis()
        );

        log.info("Dictionary training completed for topic: {}. Compression ratio: {}",
                topic, stats.getCompressionRatio());

        return result;
    }

    private TrainingStrategy selectStrategy(DataPattern pattern) {
        switch (pattern.getType()) {
            case JSON:
                return new JsonTrainingStrategy();
            case AVRO:
            case PROTOBUF:
            case TIME_SERIES:
            case LOG_DATA:
            case BINARY:
            case TEXT:
            case UNKNOWN:
            default:
                return new GeneralTrainingStrategy();
        }
    }

    private byte[][] prepareTrainingData(List<ByteBuffer> samples, TrainingStrategy strategy) {
        List<byte[]> data = new ArrayList<>();

        for (ByteBuffer sample : samples) {
            ByteBuffer dup = sample.duplicate();
            byte[] bytes = new byte[dup.remaining()];
            dup.get(bytes);

            // Apply preprocessing if needed
            bytes = strategy.preprocess(bytes);
            data.add(bytes);
        }

        return data.toArray(new byte[0][]);
    }

    private byte[] trainDictionaryInternal(byte[][] samples, TrainingStrategy strategy) {
        try {
            TrainingParameters params = strategy.getParameters();
            int dictSize = params.getDictionarySize();

            // Use zstd-jni's dictionary trainer
            ZstdDictTrainer trainer = new ZstdDictTrainer(
                calculateTotalSize(samples),
                dictSize
            );

            // Add samples
            for (byte[] sample : samples) {
                trainer.addSample(sample);
            }

            // Train and return dictionary
            byte[] dictionary = trainer.trainSamples();
            log.debug("Trained dictionary size: {} bytes", dictionary.length);

            return dictionary;

        } catch (Exception e) {
            log.error("Dictionary training failed", e);
            throw new RuntimeException("Failed to train dictionary", e);
        }
    }

    private int calculateTotalSize(byte[][] samples) {
        int total = 0;
        for (byte[] sample : samples) {
            total += sample.length;
        }
        return total;
    }

    private CompressionStats validateDictionary(byte[] dictionary, List<ByteBuffer> samples) {
        long totalUncompressed = 0;
        long totalCompressed = 0;
        long totalCompressionTime = 0;
        long totalDecompressionTime = 0;
        int count = 0;

        for (ByteBuffer sample : samples) {
            ByteBuffer dup = sample.duplicate();
            byte[] data = new byte[dup.remaining()];
            dup.get(data);

            // Test compression
            long startCompress = System.nanoTime();
            byte[] compressed = Zstd.compress(data, dictionary, 3);
            long compressTime = System.nanoTime() - startCompress;

            // Test decompression
            long startDecompress = System.nanoTime();
            byte[] decompressed = Zstd.decompress(compressed, data.length, dictionary);
            long decompressTime = System.nanoTime() - startDecompress;

            totalUncompressed += data.length;
            totalCompressed += compressed.length;
            totalCompressionTime += compressTime;
            totalDecompressionTime += decompressTime;
            count++;
        }

        double compressionRatio = (double) totalUncompressed / totalCompressed;
        double avgCompressionTimeMs = totalCompressionTime / 1_000_000.0 / count;
        double avgDecompressionTimeMs = totalDecompressionTime / 1_000_000.0 / count;

        return new CompressionStats(
            compressionRatio,
            totalCompressed,
            totalUncompressed,
            avgCompressionTimeMs,
            avgDecompressionTimeMs
        );
    }
}
