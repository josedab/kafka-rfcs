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

/**
 * Compressed vector representation
 */
public class CompressedVector {
    public enum CompressionType {
        DELTA_BIT_PACKED,
        DICTIONARY,
        LZ4,
        GORILLA,
        RLE
    }

    private final CompressionType type;
    private final byte[] data;
    private final int valueCount;
    private final Object metadata;

    public CompressedVector(CompressionType type, byte[] data, int valueCount) {
        this(type, data, valueCount, null);
    }

    public CompressedVector(CompressionType type, byte[] data, int valueCount, Object metadata) {
        this.type = type;
        this.data = data;
        this.valueCount = valueCount;
        this.metadata = metadata;
    }

    public CompressionType getType() {
        return type;
    }

    public byte[] getData() {
        return data;
    }

    public int getValueCount() {
        return valueCount;
    }

    public Object getMetadata() {
        return metadata;
    }

    public long getCompressedSize() {
        return data.length;
    }
}
