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

import java.nio.MappedByteBuffer;

/**
 * Represents a compressed Arrow block on disk
 */
public class ArrowBlock {
    private final int blockId;
    private MappedByteBuffer memoryMappedBuffer;
    private long compressedSize;
    private long uncompressedSize;

    public ArrowBlock(int blockId) {
        this.blockId = blockId;
    }

    public void setMemoryMappedBuffer(MappedByteBuffer buffer) {
        this.memoryMappedBuffer = buffer;
        this.compressedSize = buffer.capacity();
    }

    public int getBlockId() {
        return blockId;
    }

    public MappedByteBuffer getMemoryMappedBuffer() {
        return memoryMappedBuffer;
    }

    public long getCompressedSize() {
        return compressedSize;
    }

    public long getUncompressedSize() {
        return uncompressedSize;
    }

    public void setUncompressedSize(long uncompressedSize) {
        this.uncompressedSize = uncompressedSize;
    }
}
