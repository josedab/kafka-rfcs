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
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;

import java.util.HashMap;
import java.util.Map;

/**
 * Columnar compression using type-specific strategies
 */
public class ColumnarCompressor {
    private final Map<Class<? extends ArrowType>, CompressionStrategy> strategies;

    public ColumnarCompressor() {
        strategies = new HashMap<>();
        strategies.put(ArrowType.Int.class, new IntegerCompression());
        strategies.put(ArrowType.FloatingPoint.class, new FloatingPointCompression());
        strategies.put(ArrowType.Utf8.class, new StringCompression());
        strategies.put(ArrowType.Timestamp.class, new TimestampCompression());
    }

    /**
     * Compress a VectorSchemaRoot into a CompressedBlock
     */
    public CompressedBlock compress(VectorSchemaRoot batch) {
        CompressedBlock block = new CompressedBlock();

        for (FieldVector vector : batch.getFieldVectors()) {
            ArrowType type = vector.getField().getType();
            CompressionStrategy strategy = strategies.get(type.getClass());

            if (strategy != null) {
                CompressedVector compressed = strategy.compress(vector);
                block.addVector(compressed);
            }
        }

        return block;
    }

    /**
     * Decompress a CompressedBlock back to VectorSchemaRoot
     */
    public VectorSchemaRoot decompress(CompressedBlock block) {
        // TODO: Implement decompression
        return null;
    }
}
