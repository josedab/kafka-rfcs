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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Bloom filter implementation for efficiently testing key membership in log segments.
 * <p>
 * A Bloom filter is a space-efficient probabilistic data structure that supports
 * two operations:
 * - add(key): Add a key to the filter
 * - mightContain(key): Test if a key might be in the set
 * <p>
 * Bloom filters can have false positives (saying a key exists when it doesn't)
 * but never false negatives (saying a key doesn't exist when it does).
 * This makes them perfect for filtering out segments that definitely don't contain
 * a key during compaction.
 * <p>
 * This implementation uses multiple hash functions and a BitSet for storage.
 */
public class BloomFilterIndex {
    private static final Logger log = LoggerFactory.getLogger(BloomFilterIndex.class);

    private static final double DEFAULT_FALSE_POSITIVE_RATE = 0.01; // 1% FP rate
    private static final int MIN_BIT_SIZE = 1024;
    private static final int MAX_BIT_SIZE = 1024 * 1024 * 10; // 10MB

    private final BitSet bitSet;
    private final int bitSize;
    private final int numHashFunctions;
    private final long expectedKeys;
    private final double falsePositiveRate;
    private long keysAdded = 0;

    /**
     * Create a Bloom filter for the expected number of keys.
     *
     * @param expectedKeys Expected number of keys to add
     */
    public BloomFilterIndex(long expectedKeys) {
        this(expectedKeys, DEFAULT_FALSE_POSITIVE_RATE);
    }

    /**
     * Create a Bloom filter with custom false positive rate.
     *
     * @param expectedKeys Expected number of keys to add
     * @param falsePositiveRate Desired false positive rate (0.0 to 1.0)
     */
    public BloomFilterIndex(long expectedKeys, double falsePositiveRate) {
        if (expectedKeys <= 0) {
            throw new IllegalArgumentException("Expected keys must be positive");
        }
        if (falsePositiveRate <= 0 || falsePositiveRate >= 1) {
            throw new IllegalArgumentException("False positive rate must be between 0 and 1");
        }

        this.expectedKeys = expectedKeys;
        this.falsePositiveRate = falsePositiveRate;

        // Calculate optimal bit size: m = -n * ln(p) / (ln(2)^2)
        this.bitSize = calculateOptimalBitSize(expectedKeys, falsePositiveRate);

        // Calculate optimal number of hash functions: k = (m/n) * ln(2)
        this.numHashFunctions = calculateOptimalHashFunctions(bitSize, expectedKeys);

        this.bitSet = new BitSet(bitSize);

        log.debug("Created BloomFilter: expectedKeys={}, fpRate={}, bitSize={}, numHashes={}",
            expectedKeys, falsePositiveRate, bitSize, numHashFunctions);
    }

    /**
     * Add a key to the Bloom filter.
     *
     * @param key The key to add
     */
    public void add(byte[] key) {
        if (key == null) {
            throw new IllegalArgumentException("Key cannot be null");
        }

        // Compute hash positions and set bits
        for (int i = 0; i < numHashFunctions; i++) {
            int hash = hash(key, i);
            int position = Math.abs(hash % bitSize);
            bitSet.set(position);
        }

        keysAdded++;

        if (keysAdded > expectedKeys * 1.5) {
            log.warn("Bloom filter exceeded expected capacity: expected={}, added={}. " +
                "False positive rate may be higher than configured.",
                expectedKeys, keysAdded);
        }
    }

    /**
     * Test if a key might be in the set.
     *
     * @param key The key to test
     * @return true if the key might be present (with false positive probability),
     *         false if the key is definitely not present
     */
    public boolean mightContain(byte[] key) {
        if (key == null) {
            return false;
        }

        // Check all hash positions
        for (int i = 0; i < numHashFunctions; i++) {
            int hash = hash(key, i);
            int position = Math.abs(hash % bitSize);
            if (!bitSet.get(position)) {
                // Definitely not present
                return false;
            }
        }

        // Might be present (could be false positive)
        return true;
    }

    /**
     * Filter segments to only those that might contain the key.
     *
     * @param segments List of segments to filter
     * @param key The key to search for
     * @return Filtered list of segments that might contain the key
     */
    public static List<LogSegment> filterSegments(List<LogSegment> segments, byte[] key) {
        return segments.stream()
            .filter(segment -> {
                BloomFilterIndex filter = segment.getBloomFilter();
                return filter == null || filter.mightContain(key);
            })
            .collect(Collectors.toList());
    }

    /**
     * Get the current false positive probability based on keys added.
     *
     * @return Estimated false positive rate
     */
    public double getCurrentFalsePositiveRate() {
        if (keysAdded == 0) {
            return 0.0;
        }
        // FP rate = (1 - e^(-kn/m))^k
        double exponent = -((double) numHashFunctions * keysAdded) / bitSize;
        double base = 1 - Math.exp(exponent);
        return Math.pow(base, numHashFunctions);
    }

    /**
     * Get the number of keys added to this filter.
     */
    public long getKeysAdded() {
        return keysAdded;
    }

    /**
     * Get the size in bits.
     */
    public int getBitSize() {
        return bitSize;
    }

    /**
     * Get the number of hash functions.
     */
    public int getNumHashFunctions() {
        return numHashFunctions;
    }

    /**
     * Get the approximate memory usage in bytes.
     */
    public long getMemoryUsageBytes() {
        // BitSet uses one long (8 bytes) per 64 bits
        return (long) Math.ceil(bitSize / 8.0);
    }

    /**
     * Clear all bits in the filter.
     */
    public void clear() {
        bitSet.clear();
        keysAdded = 0;
    }

    /**
     * Calculate optimal bit size for given parameters.
     */
    private static int calculateOptimalBitSize(long expectedKeys, double falsePositiveRate) {
        double bitsPerKey = -Math.log(falsePositiveRate) / (Math.log(2) * Math.log(2));
        int calculatedSize = (int) Math.ceil(expectedKeys * bitsPerKey);

        // Clamp to reasonable bounds
        return Math.max(MIN_BIT_SIZE, Math.min(MAX_BIT_SIZE, calculatedSize));
    }

    /**
     * Calculate optimal number of hash functions.
     */
    private static int calculateOptimalHashFunctions(int bitSize, long expectedKeys) {
        int k = (int) Math.ceil((bitSize / (double) expectedKeys) * Math.log(2));
        return Math.max(1, Math.min(10, k)); // Between 1 and 10 hash functions
    }

    /**
     * Compute hash for a key with a seed.
     * Uses a variation of murmur hash for good distribution.
     */
    private int hash(byte[] key, int seed) {
        // Simple hash combining key bytes with seed
        int hash = seed;
        for (byte b : key) {
            hash = 31 * hash + (b & 0xFF);
        }

        // Additional mixing for better distribution
        hash ^= hash >>> 16;
        hash *= 0x85ebca6b;
        hash ^= hash >>> 13;
        hash *= 0xc2b2ae35;
        hash ^= hash >>> 16;

        return hash;
    }

    @Override
    public String toString() {
        return "BloomFilterIndex{" +
            "bitSize=" + bitSize +
            ", numHashFunctions=" + numHashFunctions +
            ", expectedKeys=" + expectedKeys +
            ", keysAdded=" + keysAdded +
            ", configuredFpRate=" + String.format("%.4f", falsePositiveRate) +
            ", currentFpRate=" + String.format("%.4f", getCurrentFalsePositiveRate()) +
            ", memoryBytes=" + getMemoryUsageBytes() +
            '}';
    }

    /**
     * Wrapper for byte arrays to use as keys.
     */
    public static class ByteArray {
        private final byte[] bytes;
        private final int hashCode;

        public ByteArray(byte[] bytes) {
            this.bytes = bytes;
            this.hashCode = Arrays.hashCode(bytes);
        }

        public byte[] getBytes() {
            return bytes;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            ByteArray byteArray = (ByteArray) o;
            return Arrays.equals(bytes, byteArray.bytes);
        }

        @Override
        public int hashCode() {
            return hashCode;
        }
    }
}
