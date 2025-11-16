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
 * Configuration constants for adaptive compression.
 */
public class AdaptiveCompressionConfig {

    // Enable/disable adaptive compression
    public static final String ADAPTIVE_COMPRESSION_ENABLED = "adaptive.compression.enabled";
    public static final boolean ADAPTIVE_COMPRESSION_ENABLED_DEFAULT = true;

    // Dictionary training configuration
    public static final String TRAINING_ENABLED = "adaptive.compression.training.enabled";
    public static final boolean TRAINING_ENABLED_DEFAULT = true;

    public static final String TRAINING_INTERVAL_MS = "adaptive.compression.training.interval.ms";
    public static final long TRAINING_INTERVAL_MS_DEFAULT = 3600000L; // 1 hour

    public static final String TRAINING_MIN_SAMPLES = "adaptive.compression.training.min.samples";
    public static final int TRAINING_MIN_SAMPLES_DEFAULT = 1000;

    public static final String DICTIONARY_SIZE = "adaptive.compression.dictionary.size";
    public static final int DICTIONARY_SIZE_DEFAULT = 65536; // 64KB

    // Hardware acceleration configuration
    public static final String HARDWARE_ACCELERATION = "adaptive.compression.hardware.acceleration";
    public static final String HARDWARE_ACCELERATION_DEFAULT = "auto"; // auto|qat|gpu|cpu

    public static final String GPU_DEVICE = "adaptive.compression.gpu.device";
    public static final int GPU_DEVICE_DEFAULT = 0;

    // Strategy selection
    public static final String STRATEGY_SELECTION = "adaptive.compression.strategy.selection";
    public static final String STRATEGY_SELECTION_DEFAULT = "ml"; // ml|heuristic|fixed

    public static final String FALLBACK_COMPRESSION = "adaptive.compression.fallback";
    public static final String FALLBACK_COMPRESSION_DEFAULT = "lz4";

    // Storage configuration
    public static final String DICTIONARY_STORAGE_DIR = "adaptive.compression.dict.storage.dir";
    public static final String DICTIONARY_STORAGE_DIR_DEFAULT = "/tmp/kafka-dictionaries";

    // Performance tuning
    public static final String COMPRESSION_LEVEL = "adaptive.compression.level";
    public static final int COMPRESSION_LEVEL_DEFAULT = 3;

    public static final String DICTIONARY_EXPIRATION_DAYS = "adaptive.compression.dict.expiration.days";
    public static final int DICTIONARY_EXPIRATION_DAYS_DEFAULT = 7;

    public static final String RETRAINING_THRESHOLD = "adaptive.compression.retraining.threshold";
    public static final double RETRAINING_THRESHOLD_DEFAULT = 0.8; // 20% degradation triggers retrain

    private AdaptiveCompressionConfig() {
        // Utility class, no instances
    }

    /**
     * Get a boolean configuration value.
     */
    public static boolean getBoolean(String key, boolean defaultValue) {
        String value = System.getProperty(key);
        return value != null ? Boolean.parseBoolean(value) : defaultValue;
    }

    /**
     * Get an integer configuration value.
     */
    public static int getInt(String key, int defaultValue) {
        String value = System.getProperty(key);
        try {
            return value != null ? Integer.parseInt(value) : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Get a long configuration value.
     */
    public static long getLong(String key, long defaultValue) {
        String value = System.getProperty(key);
        try {
            return value != null ? Long.parseLong(value) : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Get a double configuration value.
     */
    public static double getDouble(String key, double defaultValue) {
        String value = System.getProperty(key);
        try {
            return value != null ? Double.parseDouble(value) : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Get a string configuration value.
     */
    public static String getString(String key, String defaultValue) {
        String value = System.getProperty(key);
        return value != null ? value : defaultValue;
    }
}
