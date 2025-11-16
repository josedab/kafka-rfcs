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

/**
 * Training strategy optimized for JSON data.
 */
public class JsonTrainingStrategy implements TrainingStrategy {

    @Override
    public int getDictionarySize() {
        return 32 * 1024; // 32KB for JSON
    }

    @Override
    public TrainingParameters getParameters() {
        return TrainingParameters.builder()
            .dictionarySize(getDictionarySize())
            .sampleSize(100 * 1024)      // 100KB samples
            .compressionLevel(6)
            .enableFieldAnalysis(true)
            .enableKeyDeduplication(true)
            .build();
    }

    @Override
    public byte[] preprocess(byte[] data) {
        // JSON-specific preprocessing could include:
        // - Normalize whitespace
        // - Sort keys for better compression
        // For now, return as-is
        return data;
    }
}
