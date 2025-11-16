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
 * Parameters for dictionary training.
 */
public class TrainingParameters {

    private final int dictionarySize;
    private final int sampleSize;
    private final int compressionLevel;
    private final boolean enableFieldAnalysis;
    private final boolean enableKeyDeduplication;
    private final boolean enableDeltaEncoding;
    private final boolean enableXorEncoding;

    private TrainingParameters(Builder builder) {
        this.dictionarySize = builder.dictionarySize;
        this.sampleSize = builder.sampleSize;
        this.compressionLevel = builder.compressionLevel;
        this.enableFieldAnalysis = builder.enableFieldAnalysis;
        this.enableKeyDeduplication = builder.enableKeyDeduplication;
        this.enableDeltaEncoding = builder.enableDeltaEncoding;
        this.enableXorEncoding = builder.enableXorEncoding;
    }

    public static Builder builder() {
        return new Builder();
    }

    public int getDictionarySize() {
        return dictionarySize;
    }

    public int getSampleSize() {
        return sampleSize;
    }

    public int getCompressionLevel() {
        return compressionLevel;
    }

    public boolean isEnableFieldAnalysis() {
        return enableFieldAnalysis;
    }

    public boolean isEnableKeyDeduplication() {
        return enableKeyDeduplication;
    }

    public boolean isEnableDeltaEncoding() {
        return enableDeltaEncoding;
    }

    public boolean isEnableXorEncoding() {
        return enableXorEncoding;
    }

    public static class Builder {
        private int dictionarySize = 65536; // 64KB default
        private int sampleSize = 102400;    // 100KB default
        private int compressionLevel = 3;
        private boolean enableFieldAnalysis = false;
        private boolean enableKeyDeduplication = false;
        private boolean enableDeltaEncoding = false;
        private boolean enableXorEncoding = false;

        public Builder dictionarySize(int dictionarySize) {
            this.dictionarySize = dictionarySize;
            return this;
        }

        public Builder sampleSize(int sampleSize) {
            this.sampleSize = sampleSize;
            return this;
        }

        public Builder compressionLevel(int compressionLevel) {
            this.compressionLevel = compressionLevel;
            return this;
        }

        public Builder enableFieldAnalysis(boolean enable) {
            this.enableFieldAnalysis = enable;
            return this;
        }

        public Builder enableKeyDeduplication(boolean enable) {
            this.enableKeyDeduplication = enable;
            return this;
        }

        public Builder enableDeltaEncoding(boolean enable) {
            this.enableDeltaEncoding = enable;
            return this;
        }

        public Builder enableXorEncoding(boolean enable) {
            this.enableXorEncoding = enable;
            return this;
        }

        public TrainingParameters build() {
            return new TrainingParameters(this);
        }
    }
}
