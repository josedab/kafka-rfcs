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

package org.apache.kafka.common.compress.adaptive;

import com.github.luben.zstd.Zstd;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Hardware acceleration support for compression.
 * This implementation provides a framework for hardware-accelerated compression
 * using Intel QAT (QuickAssist Technology) or GPU acceleration.
 *
 * Note: This is a placeholder implementation. Production would require:
 * - Intel QAT libraries (libqat, qatzip)
 * - NVIDIA nvCOMP libraries for GPU acceleration
 * - Proper JNI bindings or native libraries
 */
public class CompressionAccelerator {

    private static final Logger log = LoggerFactory.getLogger(CompressionAccelerator.class);

    private final boolean hardwareAvailable;
    private final AcceleratorType acceleratorType;

    public enum AcceleratorType {
        NONE,
        INTEL_QAT,
        NVIDIA_GPU,
        SOFTWARE
    }

    public CompressionAccelerator() {
        // Detect available hardware acceleration
        this.acceleratorType = detectAccelerator();
        this.hardwareAvailable = (acceleratorType != AcceleratorType.NONE &&
                                 acceleratorType != AcceleratorType.SOFTWARE);

        if (hardwareAvailable) {
            log.info("Hardware acceleration enabled: {}", acceleratorType);
        } else {
            log.info("Using software compression (no hardware acceleration detected)");
        }
    }

    /**
     * Compress data with hardware acceleration if available.
     */
    public byte[] acceleratedCompress(byte[] data, byte[] dictionary, int compressionLevel) {
        switch (acceleratorType) {
            case INTEL_QAT:
                return compressWithQAT(data, dictionary, compressionLevel);
            case NVIDIA_GPU:
                return compressWithGPU(data, dictionary, compressionLevel);
            case SOFTWARE:
            case NONE:
            default:
                return softwareCompress(data, dictionary, compressionLevel);
        }
    }

    /**
     * Decompress data with hardware acceleration if available.
     */
    public byte[] acceleratedDecompress(byte[] compressedData, byte[] dictionary, int originalSize) {
        switch (acceleratorType) {
            case INTEL_QAT:
                return decompressWithQAT(compressedData, dictionary, originalSize);
            case NVIDIA_GPU:
                return decompressWithGPU(compressedData, dictionary, originalSize);
            case SOFTWARE:
            case NONE:
            default:
                return softwareDecompress(compressedData, dictionary, originalSize);
        }
    }

    public boolean isHardwareAvailable() {
        return hardwareAvailable;
    }

    public AcceleratorType getAcceleratorType() {
        return acceleratorType;
    }

    private AcceleratorType detectAccelerator() {
        // Try to detect Intel QAT
        if (isQATAvailable()) {
            return AcceleratorType.INTEL_QAT;
        }

        // Try to detect NVIDIA GPU
        if (isGPUAvailable()) {
            return AcceleratorType.NVIDIA_GPU;
        }

        // Fall back to software
        return AcceleratorType.SOFTWARE;
    }

    private boolean isQATAvailable() {
        // Check for Intel QAT hardware and libraries
        // In production, this would check for /dev/qat_* devices
        // and verify QATzip library is available
        try {
            // Placeholder: check system property or config
            String qatEnabled = System.getProperty("kafka.compression.qat.enabled", "false");
            return Boolean.parseBoolean(qatEnabled);
        } catch (Exception e) {
            log.debug("Intel QAT detection failed", e);
            return false;
        }
    }

    private boolean isGPUAvailable() {
        // Check for NVIDIA GPU with compression support
        // In production, this would check for CUDA runtime
        // and nvCOMP library availability
        try {
            String gpuEnabled = System.getProperty("kafka.compression.gpu.enabled", "false");
            return Boolean.parseBoolean(gpuEnabled);
        } catch (Exception e) {
            log.debug("GPU detection failed", e);
            return false;
        }
    }

    private byte[] compressWithQAT(byte[] data, byte[] dictionary, int level) {
        // Placeholder for Intel QAT compression
        // In production, this would use QATzip library via JNI
        log.debug("QAT compression not implemented, falling back to software");
        return softwareCompress(data, dictionary, level);
    }

    private byte[] decompressWithQAT(byte[] data, byte[] dictionary, int originalSize) {
        // Placeholder for Intel QAT decompression
        log.debug("QAT decompression not implemented, falling back to software");
        return softwareDecompress(data, dictionary, originalSize);
    }

    private byte[] compressWithGPU(byte[] data, byte[] dictionary, int level) {
        // Placeholder for GPU compression using nvCOMP
        // In production, this would use NVIDIA nvCOMP library
        log.debug("GPU compression not implemented, falling back to software");
        return softwareCompress(data, dictionary, level);
    }

    private byte[] decompressWithGPU(byte[] data, byte[] dictionary, int originalSize) {
        // Placeholder for GPU decompression
        log.debug("GPU decompression not implemented, falling back to software");
        return softwareDecompress(data, dictionary, originalSize);
    }

    private byte[] softwareCompress(byte[] data, byte[] dictionary, int level) {
        if (dictionary != null && dictionary.length > 0) {
            return Zstd.compress(data, dictionary, level);
        } else {
            return Zstd.compress(data, level);
        }
    }

    private byte[] softwareDecompress(byte[] data, byte[] dictionary, int originalSize) {
        if (dictionary != null && dictionary.length > 0) {
            return Zstd.decompress(data, originalSize, dictionary);
        } else {
            return Zstd.decompress(data, originalSize);
        }
    }
}
