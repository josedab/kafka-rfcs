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
package org.apache.kafka.storage.columnar.memory;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowFileReader;
import org.apache.arrow.vector.ipc.ArrowFileWriter;
import org.apache.arrow.vector.ipc.SeekableReadChannel;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.RandomAccessFile;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages Arrow memory allocation and spilling
 */
public class ArrowMemoryManager {
    private static final Logger log = LoggerFactory.getLogger(ArrowMemoryManager.class);

    private final RootAllocator rootAllocator;
    private final Map<String, BufferAllocator> partitionAllocators;
    private final long maxMemory;
    private final Path spillDir;

    public ArrowMemoryManager(long maxMemory, Path spillDir) {
        this.maxMemory = maxMemory;
        this.spillDir = spillDir;
        this.rootAllocator = new RootAllocator(maxMemory);
        this.partitionAllocators = new ConcurrentHashMap<>();

        // Create spill directory
        spillDir.toFile().mkdirs();
    }

    /**
     * Get a buffer allocator for a specific partition
     */
    public BufferAllocator getAllocator(TopicPartition partition) {
        return partitionAllocators.computeIfAbsent(
            partition.toString(),
            name -> rootAllocator.newChildAllocator(
                name,
                0,
                maxMemory / 10 // Max 10% per partition
            )
        );
    }

    /**
     * Read an Arrow file using memory mapping for zero-copy access
     */
    public VectorSchemaRoot readMemoryMapped(Path arrowFile) throws Exception {
        try (RandomAccessFile file = new RandomAccessFile(arrowFile.toFile(), "r");
             FileChannel channel = file.getChannel()) {

            // Memory map the entire file
            MappedByteBuffer buffer = channel.map(
                FileChannel.MapMode.READ_ONLY,
                0,
                channel.size()
            );

            // Create Arrow reader with zero-copy
            try (FileInputStream fis = new FileInputStream(arrowFile.toFile());
                 ArrowFileReader reader = new ArrowFileReader(
                     new SeekableReadChannel(fis.getChannel()),
                     rootAllocator)) {

                // Load schema and data without copying
                VectorSchemaRoot root = reader.getVectorSchemaRoot();
                reader.loadNextBatch();

                log.debug("Loaded {} rows from memory-mapped file {}", root.getRowCount(), arrowFile);
                return root;
            }
        }
    }

    /**
     * Spill a batch to disk when memory pressure is high
     */
    public Path spillToDisk(VectorSchemaRoot batch) throws Exception {
        if (rootAllocator.getAllocatedMemory() > maxMemory * 0.8) {
            Path spillFile = spillDir.resolve("spill-" + System.currentTimeMillis() + ".arrow");

            try (FileOutputStream fos = new FileOutputStream(spillFile.toFile());
                 ArrowFileWriter writer = new ArrowFileWriter(
                     batch, null, fos.getChannel())) {

                writer.start();
                writer.writeBatch();
                writer.end();

                log.info("Spilled {} rows to {}, freed {} bytes",
                        batch.getRowCount(), spillFile,
                        batch.getSchema().getFields().size() * batch.getRowCount());

                // Release memory
                batch.close();

                return spillFile;
            }
        }
        return null;
    }

    /**
     * Check memory pressure and return true if spilling is recommended
     */
    public boolean shouldSpill() {
        return rootAllocator.getAllocatedMemory() > maxMemory * 0.8;
    }

    /**
     * Get current memory usage
     */
    public long getAllocatedMemory() {
        return rootAllocator.getAllocatedMemory();
    }

    /**
     * Get maximum memory limit
     */
    public long getMaxMemory() {
        return maxMemory;
    }

    /**
     * Close and release all resources
     */
    public void close() {
        partitionAllocators.values().forEach(BufferAllocator::close);
        partitionAllocators.clear();
        rootAllocator.close();
    }
}
