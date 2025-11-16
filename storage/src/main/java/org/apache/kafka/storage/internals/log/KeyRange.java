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
package org.apache.kafka.storage.internals.log;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;

/**
 * Represents a range of keys in a log segment.
 * Used for determining segment overlap in LSM-tree compaction.
 */
public class KeyRange {
    private final byte[] minKey;
    private final byte[] maxKey;

    public KeyRange(byte[] minKey, byte[] maxKey) {
        this.minKey = Objects.requireNonNull(minKey, "minKey cannot be null");
        this.maxKey = Objects.requireNonNull(maxKey, "maxKey cannot be null");
    }

    public byte[] getMinKey() {
        return minKey;
    }

    public byte[] getMaxKey() {
        return maxKey;
    }

    /**
     * Check if this key range overlaps with another.
     *
     * @param other The other key range
     * @return true if the ranges overlap
     */
    public boolean overlaps(KeyRange other) {
        // Ranges overlap if: this.max >= other.min AND this.min <= other.max
        return compareKeys(maxKey, other.minKey) >= 0 &&
               compareKeys(minKey, other.maxKey) <= 0;
    }

    /**
     * Check if this key range contains a specific key.
     *
     * @param key The key to check
     * @return true if the key is within this range
     */
    public boolean contains(byte[] key) {
        return compareKeys(key, minKey) >= 0 && compareKeys(key, maxKey) <= 0;
    }

    /**
     * Merge this key range with another to produce a range that encompasses both.
     *
     * @param other The other key range
     * @return A new key range that encompasses both ranges
     */
    public KeyRange merge(KeyRange other) {
        byte[] newMin = compareKeys(minKey, other.minKey) <= 0 ? minKey : other.minKey;
        byte[] newMax = compareKeys(maxKey, other.maxKey) >= 0 ? maxKey : other.maxKey;
        return new KeyRange(newMin, newMax);
    }

    /**
     * Compare two byte array keys lexicographically.
     *
     * @param key1 First key
     * @param key2 Second key
     * @return negative if key1 < key2, 0 if equal, positive if key1 > key2
     */
    private static int compareKeys(byte[] key1, byte[] key2) {
        return ByteBuffer.wrap(key1).compareTo(ByteBuffer.wrap(key2));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        KeyRange keyRange = (KeyRange) o;
        return Arrays.equals(minKey, keyRange.minKey) &&
               Arrays.equals(maxKey, keyRange.maxKey);
    }

    @Override
    public int hashCode() {
        int result = Arrays.hashCode(minKey);
        result = 31 * result + Arrays.hashCode(maxKey);
        return result;
    }

    @Override
    public String toString() {
        return "KeyRange{" +
            "min=" + Arrays.toString(minKey) +
            ", max=" + Arrays.toString(maxKey) +
            '}';
    }
}
