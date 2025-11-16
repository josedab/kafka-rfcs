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
package org.apache.kafka.storage.columnar.compression;

import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.IntVector;

import java.nio.ByteBuffer;

/**
 * Integer compression using delta encoding and bit packing
 */
public class IntegerCompression implements CompressionStrategy {

    @Override
    public CompressedVector compress(FieldVector vector) {
        if (!(vector instanceof IntVector)) {
            throw new IllegalArgumentException("Expected IntVector");
        }

        IntVector intVector = (IntVector) vector;

        // Calculate deltas for better compression
        int[] deltas = new int[intVector.getValueCount()];
        int previous = 0;

        for (int i = 0; i < intVector.getValueCount(); i++) {
            int current = intVector.get(i);
            deltas[i] = current - previous;
            previous = current;
        }

        // Calculate max bits needed
        int maxBits = calculateMaxBits(deltas);

        // Bit pack the deltas
        byte[] packed = bitPack(deltas, maxBits);

        return new CompressedVector(
            CompressedVector.CompressionType.DELTA_BIT_PACKED,
            packed,
            intVector.getValueCount(),
            maxBits
        );
    }

    @Override
    public FieldVector decompress(CompressedVector compressed) {
        // TODO: Implement decompression
        return null;
    }

    private int calculateMaxBits(int[] values) {
        int max = 0;
        for (int value : values) {
            max = Math.max(max, Math.abs(value));
        }
        return 32 - Integer.numberOfLeadingZeros(max);
    }

    private byte[] bitPack(int[] values, int bitsPerValue) {
        // TODO: Implement bit packing
        int totalBits = values.length * bitsPerValue;
        int totalBytes = (totalBits + 7) / 8;
        return new byte[totalBytes];
    }
}
