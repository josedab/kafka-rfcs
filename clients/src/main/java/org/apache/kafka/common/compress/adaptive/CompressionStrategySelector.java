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

import java.util.HashMap;
import java.util.Map;

/**
 * Selects the optimal compression strategy based on data patterns.
 * In production, this would use ML models for prediction.
 */
public class CompressionStrategySelector {

    private static final Logger log = LoggerFactory.getLogger(CompressionStrategySelector.class);

    private final Map<String, CompressionStrategy> strategies = new HashMap<>();
    private final PatternAnalyzer patternAnalyzer;

    public CompressionStrategySelector() {
        this.patternAnalyzer = new PatternAnalyzer();
        registerStrategies();
    }

    private void registerStrategies() {
        strategies.put("json", new JsonCompressionStrategy());
        strategies.put("general", new GeneralCompressionStrategy());
        // Additional strategies would be registered here
    }

    /**
     * Select the best compression strategy for the given data sample.
     */
    public CompressionStrategy selectStrategy(byte[] sample) {
        // Analyze pattern
        DataPattern pattern = patternAnalyzer.analyze(
            java.util.Collections.singletonList(java.nio.ByteBuffer.wrap(sample))
        );

        // Select strategy based on pattern
        String strategyName = mapPatternToStrategy(pattern);

        CompressionStrategy strategy = strategies.get(strategyName);
        if (strategy == null) {
            log.debug("Unknown strategy '{}', using general strategy", strategyName);
            strategy = strategies.get("general");
        }

        log.debug("Selected compression strategy: {} for pattern: {}",
                strategyName, pattern.getType());

        return strategy;
    }

    private String mapPatternToStrategy(DataPattern pattern) {
        switch (pattern.getType()) {
            case JSON:
                return "json";
            case AVRO:
            case PROTOBUF:
            case TIME_SERIES:
            case LOG_DATA:
            case BINARY:
            case TEXT:
            case UNKNOWN:
            default:
                return "general";
        }
    }

    /**
     * JSON compression strategy.
     */
    public static class JsonCompressionStrategy implements CompressionStrategy {

        @Override
        public TrainingParameters getTrainingParameters() {
            return TrainingParameters.builder()
                .dictionarySize(32 * 1024)
                .sampleSize(100 * 1024)
                .compressionLevel(6)
                .enableFieldAnalysis(true)
                .enableKeyDeduplication(true)
                .build();
        }

        @Override
        public String getName() {
            return "json";
        }
    }

    /**
     * General compression strategy.
     */
    public static class GeneralCompressionStrategy implements CompressionStrategy {

        @Override
        public TrainingParameters getTrainingParameters() {
            return TrainingParameters.builder()
                .dictionarySize(64 * 1024)
                .sampleSize(200 * 1024)
                .compressionLevel(3)
                .build();
        }

        @Override
        public String getName() {
            return "general";
        }
    }
}
