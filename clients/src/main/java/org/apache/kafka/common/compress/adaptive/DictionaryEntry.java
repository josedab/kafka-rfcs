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
 * Cache entry for a compression dictionary.
 */
public class DictionaryEntry {

    private final String id;
    private final byte[] dictionary;
    private final double expectedRatio;
    private final long trainedAt;
    private final long expirationMs;

    public DictionaryEntry(String id, byte[] dictionary, double expectedRatio,
                          long trainedAt, long expirationMs) {
        this.id = id;
        this.dictionary = dictionary;
        this.expectedRatio = expectedRatio;
        this.trainedAt = trainedAt;
        this.expirationMs = expirationMs;
    }

    public String getId() {
        return id;
    }

    public byte[] getDictionary() {
        return dictionary;
    }

    public double getExpectedRatio() {
        return expectedRatio;
    }

    public long getTrainedAt() {
        return trainedAt;
    }

    public boolean isValid() {
        return dictionary != null && dictionary.length > 0;
    }

    public boolean isExpired() {
        return System.currentTimeMillis() - trainedAt > expirationMs;
    }
}
