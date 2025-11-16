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
import org.apache.arrow.vector.VarCharVector;

import java.util.HashMap;
import java.util.Map;

/**
 * String compression using dictionary encoding
 */
public class StringCompression implements CompressionStrategy {

    @Override
    public CompressedVector compress(FieldVector vector) {
        if (!(vector instanceof VarCharVector)) {
            throw new IllegalArgumentException("Expected VarCharVector");
        }

        VarCharVector stringVector = (VarCharVector) vector;

        // Build dictionary
        Map<String, Integer> dictionary = new HashMap<>();
        int[] encoded = new int[stringVector.getValueCount()];
        int dictId = 0;

        for (int i = 0; i < stringVector.getValueCount(); i++) {
            String value = new String(stringVector.get(i));
            Integer id = dictionary.computeIfAbsent(value, k -> dictId);
            if (id == dictId) {
                dictId++;
            }
            encoded[i] = id;
        }

        // If dictionary is effective (< 50% unique values), use dictionary encoding
        if (dictionary.size() < stringVector.getValueCount() * 0.5) {
            // TODO: Serialize dictionary and encoded values
            return new CompressedVector(
                CompressedVector.CompressionType.DICTIONARY,
                new byte[0],  // TODO: Actual serialization
                stringVector.getValueCount(),
                dictionary
            );
        }

        // Otherwise use LZ4 compression
        // TODO: Implement LZ4 compression
        return new CompressedVector(
            CompressedVector.CompressionType.LZ4,
            new byte[0],
            stringVector.getValueCount()
        );
    }

    @Override
    public FieldVector decompress(CompressedVector compressed) {
        // TODO: Implement decompression
        return null;
    }
}
