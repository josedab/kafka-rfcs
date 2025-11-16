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

public class KeyRangeTest {

    @Test
    public void testBasicRange() {
        byte[] minKey = "a".getBytes(StandardCharsets.UTF_8);
        byte[] maxKey = "z".getBytes(StandardCharsets.UTF_8);

        KeyRange range = new KeyRange(minKey, maxKey);

        assertArrayEquals(minKey, range.getMinKey());
        assertArrayEquals(maxKey, range.getMaxKey());
    }

    @Test
    public void testContains() {
        byte[] minKey = "b".getBytes(StandardCharsets.UTF_8);
        byte[] maxKey = "y".getBytes(StandardCharsets.UTF_8);
        KeyRange range = new KeyRange(minKey, maxKey);

        // Inside range
        assertTrue(range.contains("m".getBytes(StandardCharsets.UTF_8)));
        assertTrue(range.contains("b".getBytes(StandardCharsets.UTF_8))); // min boundary
        assertTrue(range.contains("y".getBytes(StandardCharsets.UTF_8))); // max boundary

        // Outside range
        assertFalse(range.contains("a".getBytes(StandardCharsets.UTF_8))); // before min
        assertFalse(range.contains("z".getBytes(StandardCharsets.UTF_8))); // after max
    }

    @Test
    public void testOverlaps() {
        KeyRange range1 = new KeyRange(
            "a".getBytes(StandardCharsets.UTF_8),
            "m".getBytes(StandardCharsets.UTF_8)
        );

        KeyRange range2 = new KeyRange(
            "h".getBytes(StandardCharsets.UTF_8),
            "t".getBytes(StandardCharsets.UTF_8)
        );

        KeyRange range3 = new KeyRange(
            "n".getBytes(StandardCharsets.UTF_8),
            "z".getBytes(StandardCharsets.UTF_8)
        );

        // Overlapping ranges
        assertTrue(range1.overlaps(range2), "Range1 and Range2 should overlap");
        assertTrue(range2.overlaps(range1), "Overlap should be symmetric");

        // Non-overlapping ranges
        assertFalse(range1.overlaps(range3), "Range1 and Range3 should not overlap");
        assertTrue(range2.overlaps(range3), "Range2 and Range3 should overlap");
    }

    @Test
    public void testMerge() {
        KeyRange range1 = new KeyRange(
            "a".getBytes(StandardCharsets.UTF_8),
            "m".getBytes(StandardCharsets.UTF_8)
        );

        KeyRange range2 = new KeyRange(
            "h".getBytes(StandardCharsets.UTF_8),
            "t".getBytes(StandardCharsets.UTF_8)
        );

        KeyRange merged = range1.merge(range2);

        // Merged range should encompass both
        assertTrue(merged.contains("a".getBytes(StandardCharsets.UTF_8)));
        assertTrue(merged.contains("m".getBytes(StandardCharsets.UTF_8)));
        assertTrue(merged.contains("h".getBytes(StandardCharsets.UTF_8)));
        assertTrue(merged.contains("t".getBytes(StandardCharsets.UTF_8)));

        assertArrayEquals("a".getBytes(StandardCharsets.UTF_8), merged.getMinKey());
        assertArrayEquals("t".getBytes(StandardCharsets.UTF_8), merged.getMaxKey());
    }

    @Test
    public void testEquality() {
        KeyRange range1 = new KeyRange(
            "a".getBytes(StandardCharsets.UTF_8),
            "z".getBytes(StandardCharsets.UTF_8)
        );

        KeyRange range2 = new KeyRange(
            "a".getBytes(StandardCharsets.UTF_8),
            "z".getBytes(StandardCharsets.UTF_8)
        );

        KeyRange range3 = new KeyRange(
            "b".getBytes(StandardCharsets.UTF_8),
            "z".getBytes(StandardCharsets.UTF_8)
        );

        assertEquals(range1, range2);
        assertNotEquals(range1, range3);
        assertEquals(range1.hashCode(), range2.hashCode());
    }

    @Test
    public void testNullKeys() {
        assertThrows(NullPointerException.class, () -> {
            new KeyRange(null, "z".getBytes(StandardCharsets.UTF_8));
        });

        assertThrows(NullPointerException.class, () -> {
            new KeyRange("a".getBytes(StandardCharsets.UTF_8), null);
        });
    }
}
