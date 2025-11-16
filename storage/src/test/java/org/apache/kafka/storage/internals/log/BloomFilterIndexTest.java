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

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

public class BloomFilterIndexTest {

    @Test
    public void testBasicAddAndContains() {
        BloomFilterIndex filter = new BloomFilterIndex(1000);

        byte[] key1 = "test-key-1".getBytes(StandardCharsets.UTF_8);
        byte[] key2 = "test-key-2".getBytes(StandardCharsets.UTF_8);
        byte[] key3 = "test-key-3".getBytes(StandardCharsets.UTF_8);

        // Add keys
        filter.add(key1);
        filter.add(key2);

        // Keys added should be present
        assertTrue(filter.mightContain(key1), "Filter should contain key1");
        assertTrue(filter.mightContain(key2), "Filter should contain key2");

        // Key not added should likely not be present (may have false positive)
        // We can't assert false here due to probabilistic nature
    }

    @Test
    public void testNoFalseNegatives() {
        BloomFilterIndex filter = new BloomFilterIndex(100);

        // Add 100 keys
        byte[][] keys = new byte[100][];
        for (int i = 0; i < 100; i++) {
            keys[i] = ("key-" + i).getBytes(StandardCharsets.UTF_8);
            filter.add(keys[i]);
        }

        // All added keys must be found (no false negatives)
        for (int i = 0; i < 100; i++) {
            assertTrue(filter.mightContain(keys[i]),
                "Filter must contain all added keys (no false negatives)");
        }
    }

    @Test
    public void testFalsePositiveRate() {
        int expectedKeys = 1000;
        double targetFpr = 0.01;
        BloomFilterIndex filter = new BloomFilterIndex(expectedKeys, targetFpr);

        // Add expected number of keys
        for (int i = 0; i < expectedKeys; i++) {
            filter.add(("key-" + i).getBytes(StandardCharsets.UTF_8));
        }

        // Test with keys not added
        int falsePositives = 0;
        int testSize = 1000;
        for (int i = expectedKeys; i < expectedKeys + testSize; i++) {
            if (filter.mightContain(("key-" + i).getBytes(StandardCharsets.UTF_8))) {
                falsePositives++;
            }
        }

        double actualFpr = (double) falsePositives / testSize;

        // Actual FPR should be reasonably close to target
        assertTrue(actualFpr < targetFpr * 3,
            "False positive rate should be reasonable. Expected: " + targetFpr +
            ", Actual: " + actualFpr);
    }

    @Test
    public void testClear() {
        BloomFilterIndex filter = new BloomFilterIndex(100);

        byte[] key = "test-key".getBytes(StandardCharsets.UTF_8);
        filter.add(key);
        assertTrue(filter.mightContain(key));

        filter.clear();
        assertEquals(0, filter.getKeysAdded());
    }

    @Test
    public void testMemoryUsage() {
        BloomFilterIndex filter = new BloomFilterIndex(1000);

        long memoryBytes = filter.getMemoryUsageBytes();
        assertTrue(memoryBytes > 0, "Memory usage should be positive");
        assertTrue(memoryBytes < 100000, "Memory usage should be reasonable");
    }

    @Test
    public void testNullKey() {
        BloomFilterIndex filter = new BloomFilterIndex(100);

        assertThrows(IllegalArgumentException.class, () -> filter.add(null));
        assertFalse(filter.mightContain(null));
    }

    @Test
    public void testInvalidParameters() {
        assertThrows(IllegalArgumentException.class,
            () -> new BloomFilterIndex(0),
            "Should reject zero expected keys");

        assertThrows(IllegalArgumentException.class,
            () -> new BloomFilterIndex(-1),
            "Should reject negative expected keys");

        assertThrows(IllegalArgumentException.class,
            () -> new BloomFilterIndex(100, 0),
            "Should reject zero FPR");

        assertThrows(IllegalArgumentException.class,
            () -> new BloomFilterIndex(100, 1.0),
            "Should reject FPR >= 1.0");
    }

    @Test
    public void testGetCurrentFalsePositiveRate() {
        BloomFilterIndex filter = new BloomFilterIndex(100);

        // Initially should be 0
        assertEquals(0.0, filter.getCurrentFalsePositiveRate(), 0.001);

        // Add some keys
        for (int i = 0; i < 50; i++) {
            filter.add(("key-" + i).getBytes(StandardCharsets.UTF_8));
        }

        // Should increase but stay reasonable
        double fpr = filter.getCurrentFalsePositiveRate();
        assertTrue(fpr > 0, "FPR should be positive after adding keys");
        assertTrue(fpr < 0.1, "FPR should be reasonable");
    }

    @Test
    public void testByteArrayWrapper() {
        byte[] bytes1 = "test".getBytes(StandardCharsets.UTF_8);
        byte[] bytes2 = "test".getBytes(StandardCharsets.UTF_8);
        byte[] bytes3 = "different".getBytes(StandardCharsets.UTF_8);

        BloomFilterIndex.ByteArray wrapper1 = new BloomFilterIndex.ByteArray(bytes1);
        BloomFilterIndex.ByteArray wrapper2 = new BloomFilterIndex.ByteArray(bytes2);
        BloomFilterIndex.ByteArray wrapper3 = new BloomFilterIndex.ByteArray(bytes3);

        assertEquals(wrapper1, wrapper2, "Equal byte arrays should have equal wrappers");
        assertNotEquals(wrapper1, wrapper3, "Different byte arrays should have different wrappers");
        assertEquals(wrapper1.hashCode(), wrapper2.hashCode(),
            "Equal wrappers should have equal hash codes");
    }
}
