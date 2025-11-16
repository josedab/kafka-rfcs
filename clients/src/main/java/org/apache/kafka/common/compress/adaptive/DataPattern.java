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

import java.util.Map;
import java.util.Objects;

/**
 * Represents the detected pattern type and characteristics of data samples.
 * Used by the ML pattern analyzer to determine optimal compression strategies.
 */
public class DataPattern {

    public enum PatternType {
        JSON,
        AVRO,
        PROTOBUF,
        TIME_SERIES,
        LOG_DATA,
        BINARY,
        TEXT,
        UNKNOWN
    }

    private PatternType type;
    private double entropy;
    private double repetitionRate;
    private Map<String, Object> fieldStructure;
    private double confidence;

    public DataPattern() {
        this.type = PatternType.UNKNOWN;
        this.entropy = 0.0;
        this.repetitionRate = 0.0;
        this.confidence = 0.0;
    }

    public PatternType getType() {
        return type;
    }

    public void setType(PatternType type) {
        this.type = type;
    }

    public double getEntropy() {
        return entropy;
    }

    public void setEntropy(double entropy) {
        this.entropy = entropy;
    }

    public double getRepetitionRate() {
        return repetitionRate;
    }

    public void setRepetitionRate(double repetitionRate) {
        this.repetitionRate = repetitionRate;
    }

    public Map<String, Object> getFieldStructure() {
        return fieldStructure;
    }

    public void setFieldStructure(Map<String, Object> fieldStructure) {
        this.fieldStructure = fieldStructure;
    }

    public double getConfidence() {
        return confidence;
    }

    public void setConfidence(double confidence) {
        this.confidence = confidence;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DataPattern that = (DataPattern) o;
        return Double.compare(that.entropy, entropy) == 0 &&
               Double.compare(that.repetitionRate, repetitionRate) == 0 &&
               Double.compare(that.confidence, confidence) == 0 &&
               type == that.type &&
               Objects.equals(fieldStructure, that.fieldStructure);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, entropy, repetitionRate, fieldStructure, confidence);
    }

    @Override
    public String toString() {
        return "DataPattern{" +
               "type=" + type +
               ", entropy=" + entropy +
               ", repetitionRate=" + repetitionRate +
               ", confidence=" + confidence +
               '}';
    }
}
