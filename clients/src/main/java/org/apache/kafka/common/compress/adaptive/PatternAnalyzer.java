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

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Analyzes data patterns using statistical methods and heuristics.
 * In a full implementation, this would use ML models for pattern detection.
 */
public class PatternAnalyzer {

    private static final Logger log = LoggerFactory.getLogger(PatternAnalyzer.class);

    /**
     * Analyze data samples to detect patterns.
     * This implementation uses heuristic-based detection.
     * A production implementation would use trained ML models.
     */
    public DataPattern analyze(List<ByteBuffer> samples) {
        if (samples == null || samples.isEmpty()) {
            return createUnknownPattern();
        }

        DataPattern pattern = new DataPattern();

        // Detect pattern type using heuristics
        DataPattern.PatternType type = detectPatternType(samples);
        pattern.setType(type);

        // Calculate entropy
        double entropy = calculateEntropy(samples);
        pattern.setEntropy(entropy);

        // Calculate repetition rate
        double repetitionRate = calculateRepetition(samples);
        pattern.setRepetitionRate(repetitionRate);

        // Detect field structure
        Map<String, Object> structure = detectFieldStructure(samples);
        pattern.setFieldStructure(structure);

        // Set confidence based on sample size and consistency
        double confidence = calculateConfidence(samples, type);
        pattern.setConfidence(confidence);

        log.debug("Analyzed data pattern: {}", pattern);

        return pattern;
    }

    private DataPattern createUnknownPattern() {
        DataPattern pattern = new DataPattern();
        pattern.setType(DataPattern.PatternType.UNKNOWN);
        pattern.setConfidence(0.0);
        return pattern;
    }

    private DataPattern.PatternType detectPatternType(List<ByteBuffer> samples) {
        // Sample the first buffer for pattern detection
        ByteBuffer first = samples.get(0);
        byte[] bytes = new byte[Math.min(1024, first.remaining())];
        first.duplicate().get(bytes);

        // Simple heuristic-based detection
        if (looksLikeJson(bytes)) {
            return DataPattern.PatternType.JSON;
        } else if (looksLikeAvro(bytes)) {
            return DataPattern.PatternType.AVRO;
        } else if (looksLikeProtobuf(bytes)) {
            return DataPattern.PatternType.PROTOBUF;
        } else if (looksLikeTimeSeries(bytes)) {
            return DataPattern.PatternType.TIME_SERIES;
        } else if (looksLikeLogData(bytes)) {
            return DataPattern.PatternType.LOG_DATA;
        } else if (looksLikeText(bytes)) {
            return DataPattern.PatternType.TEXT;
        } else {
            return DataPattern.PatternType.BINARY;
        }
    }

    private boolean looksLikeJson(byte[] bytes) {
        // Check for common JSON patterns
        for (int i = 0; i < Math.min(100, bytes.length); i++) {
            if (bytes[i] == '{' || bytes[i] == '[') {
                return true;
            }
            if (!Character.isWhitespace(bytes[i])) {
                break;
            }
        }
        return false;
    }

    private boolean looksLikeAvro(byte[] bytes) {
        // Avro binary format typically starts with specific byte patterns
        return bytes.length > 4 && bytes[0] == 'O' && bytes[1] == 'b' && bytes[2] == 'j';
    }

    private boolean looksLikeProtobuf(byte[] bytes) {
        // Protobuf uses field tags with wire types
        // This is a simplified check
        if (bytes.length < 2) return false;
        // Check for valid field tags (1-15 with wire types 0-5)
        int firstByte = bytes[0] & 0xFF;
        return (firstByte > 0 && firstByte < 120);
    }

    private boolean looksLikeTimeSeries(byte[] bytes) {
        // Time series data often has regular numeric patterns
        // This is a placeholder for more sophisticated detection
        return false; // Simplified
    }

    private boolean looksLikeLogData(byte[] bytes) {
        // Look for common log patterns (timestamps, severity levels)
        String sample = new String(bytes, 0, Math.min(200, bytes.length));
        return sample.contains("INFO") || sample.contains("ERROR") ||
               sample.contains("DEBUG") || sample.contains("WARN");
    }

    private boolean looksLikeText(byte[] bytes) {
        // Check if most bytes are printable ASCII
        int printable = 0;
        for (int i = 0; i < Math.min(100, bytes.length); i++) {
            if ((bytes[i] >= 32 && bytes[i] < 127) || bytes[i] == '\n' || bytes[i] == '\r' || bytes[i] == '\t') {
                printable++;
            }
        }
        return printable > 80; // More than 80% printable
    }

    private double calculateEntropy(List<ByteBuffer> samples) {
        // Calculate Shannon entropy
        long[] freq = new long[256];
        long total = 0;

        for (ByteBuffer buffer : samples) {
            ByteBuffer dup = buffer.duplicate();
            while (dup.hasRemaining()) {
                freq[dup.get() & 0xFF]++;
                total++;
            }
        }

        double entropy = 0.0;
        for (long count : freq) {
            if (count > 0) {
                double p = (double) count / total;
                entropy -= p * (Math.log(p) / Math.log(2));
            }
        }

        return entropy;
    }

    private double calculateRepetition(List<ByteBuffer> samples) {
        // Calculate repetition rate using a simple n-gram approach
        Map<Integer, Integer> bigrams = new HashMap<>();
        int totalBigrams = 0;

        for (ByteBuffer buffer : samples) {
            ByteBuffer dup = buffer.duplicate();
            if (dup.remaining() < 2) continue;

            int prev = dup.get() & 0xFF;
            while (dup.hasRemaining()) {
                int curr = dup.get() & 0xFF;
                int bigram = (prev << 8) | curr;
                bigrams.put(bigram, bigrams.getOrDefault(bigram, 0) + 1);
                totalBigrams++;
                prev = curr;
            }
        }

        // Calculate repetition as ratio of unique bigrams to total
        if (totalBigrams == 0) return 0.0;
        return 1.0 - ((double) bigrams.size() / totalBigrams);
    }

    private Map<String, Object> detectFieldStructure(List<ByteBuffer> samples) {
        // Simplified field structure detection
        Map<String, Object> structure = new HashMap<>();
        structure.put("samples", samples.size());
        structure.put("avgSize", samples.stream()
            .mapToInt(ByteBuffer::remaining)
            .average()
            .orElse(0.0));
        return structure;
    }

    private double calculateConfidence(List<ByteBuffer> samples, DataPattern.PatternType type) {
        // Confidence based on sample size and pattern consistency
        if (samples.size() < 10) {
            return 0.3;
        } else if (samples.size() < 100) {
            return 0.6;
        } else if (type != DataPattern.PatternType.UNKNOWN) {
            return 0.9;
        } else {
            return 0.5;
        }
    }
}
