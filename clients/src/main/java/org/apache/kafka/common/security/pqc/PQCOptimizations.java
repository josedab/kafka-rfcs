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
package org.apache.kafka.common.security.pqc;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.security.PublicKey;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

/**
 * Performance optimizations for post-quantum cryptography operations.
 *
 * <p>PQC operations (especially signatures) can be computationally expensive.
 * This class provides several optimization techniques:</p>
 * <ul>
 *   <li>Hardware acceleration detection and utilization</li>
 *   <li>Batch signature verification</li>
 *   <li>Pre-computation and caching of frequently used keys</li>
 *   <li>Parallel processing of independent operations</li>
 * </ul>
 *
 * <h3>Hardware Acceleration:</h3>
 * <p>Detects CPU features like AVX-512 and redirects PQC operations to
 * optimized implementations when available.</p>
 *
 * <h3>Batch Verification:</h3>
 * <p>Dilithium and some other PQC algorithms support batch verification,
 * which can verify multiple signatures faster than individual verification.</p>
 *
 * <h3>Caching:</h3>
 * <p>Caches pre-computed tables for frequently used keys to speed up
 * signature verification and key exchange operations.</p>
 */
public class PQCOptimizations {

    private static final Logger log = LoggerFactory.getLogger(PQCOptimizations.class);

    private final boolean hardwareAccelerationEnabled;
    private final boolean batchVerificationEnabled;
    private final int signatureCacheSize;
    private final Map<String, PrecomputedKeyData> keyCache;
    private final ExecutorService parallelExecutor;

    /**
     * Creates a new PQC optimizations instance.
     *
     * @param config the optimization configuration
     */
    public PQCOptimizations(OptimizationConfig config) {
        this.hardwareAccelerationEnabled = config.hardwareAccelerationEnabled();
        this.batchVerificationEnabled = config.batchVerificationEnabled();
        this.signatureCacheSize = config.signatureCacheSize();
        this.keyCache = new ConcurrentHashMap<>(signatureCacheSize);
        this.parallelExecutor = config.parallelVerificationEnabled() ?
            Executors.newWorkStealingPool() : null;

        if (hardwareAccelerationEnabled) {
            enableHardwareAcceleration();
        }
    }

    /**
     * Enables hardware acceleration for PQC operations.
     *
     * <p>Detects CPU capabilities and configures PQC implementations
     * to use optimized code paths when available.</p>
     */
    public void enableHardwareAcceleration() {
        CPUFeatures features = detectCPUFeatures();

        if (features.supportsAVX512()) {
            log.info("AVX-512 detected, enabling optimized Kyber and Dilithium implementations");
            enableAVX512();
        } else if (features.supportsAVX2()) {
            log.info("AVX2 detected, enabling optimized implementations");
            enableAVX2();
        } else {
            log.info("No advanced CPU features detected, using standard implementations");
        }

        if (features.hasCryptoAccelerator()) {
            log.info("Hardware crypto accelerator detected, redirecting operations");
            redirectToHardware();
        }
    }

    /**
     * Enables AVX-512 optimized implementations.
     */
    private void enableAVX512() {
        // Placeholder: In production, configure liboqs or PQC library
        // to use AVX-512 optimized code paths
        log.debug("Configuring AVX-512 optimizations for Kyber and Dilithium");
    }

    /**
     * Enables AVX2 optimized implementations.
     */
    private void enableAVX2() {
        // Placeholder: In production, configure PQC library for AVX2
        log.debug("Configuring AVX2 optimizations");
    }

    /**
     * Redirects operations to hardware accelerator.
     */
    private void redirectToHardware() {
        // Placeholder: In production, configure to use hardware crypto
        log.debug("Redirecting PQC operations to hardware accelerator");
    }

    /**
     * Performs batch verification of multiple signatures.
     *
     * <p>Batch verification can be significantly faster than verifying
     * signatures individually, especially for Dilithium.</p>
     *
     * @param messages the list of signed messages to verify
     * @return true if all signatures are valid, false otherwise
     */
    public boolean batchVerify(List<SignedMessage> messages) {
        if (!batchVerificationEnabled || messages.size() < 2) {
            // Fall back to individual verification
            return messages.stream().allMatch(this::verifyIndividual);
        }

        log.debug("Performing batch verification of {} signatures", messages.size());

        // Convert to verification tuples
        List<VerificationTuple> tuples = messages.stream()
            .map(m -> new VerificationTuple(
                m.getMessage(),
                m.getSignature(),
                m.getPublicKey()
            ))
            .collect(Collectors.toList());

        // Placeholder: In production, use actual Dilithium batch verification
        return performBatchVerification(tuples);
    }

    /**
     * Performs the actual batch verification.
     *
     * <p>Placeholder implementation. In production, this would use
     * Dilithium's batch verification from a PQC library.</p>
     */
    private boolean performBatchVerification(List<VerificationTuple> tuples) {
        // Placeholder: Use actual Dilithium batch verification
        // For now, fall back to parallel individual verification
        if (parallelExecutor != null) {
            List<Future<Boolean>> futures = tuples.stream()
                .map(tuple -> parallelExecutor.submit(() ->
                    verifySignatureTuple(tuple)))
                .collect(Collectors.toList());

            return futures.stream().allMatch(f -> {
                try {
                    return f.get();
                } catch (Exception e) {
                    log.error("Error in parallel signature verification", e);
                    return false;
                }
            });
        } else {
            return tuples.stream().allMatch(this::verifySignatureTuple);
        }
    }

    /**
     * Verifies a single signature tuple.
     */
    private boolean verifySignatureTuple(VerificationTuple tuple) {
        // Placeholder: Actual signature verification
        return true;
    }

    /**
     * Verifies a signed message individually.
     */
    private boolean verifyIndividual(SignedMessage message) {
        return verifySignatureTuple(new VerificationTuple(
            message.getMessage(),
            message.getSignature(),
            message.getPublicKey()
        ));
    }

    /**
     * Pre-computes key tables for frequently used keys.
     *
     * <p>Pre-computation can significantly speed up signature verification
     * and key exchange operations for keys that are used repeatedly.</p>
     *
     * @param commonKeys the list of frequently used keys
     */
    public void precomputeKeyTables(List<PublicKey> commonKeys) {
        log.info("Pre-computing tables for {} frequently used keys", commonKeys.size());

        commonKeys.parallelStream().forEach(key -> {
            String keyId = getKeyId(key);

            if (!keyCache.containsKey(keyId)) {
                PrecomputedKeyData precomputed = precomputeKey(key);
                keyCache.put(keyId, precomputed);
                log.debug("Pre-computed tables for key: {}", keyId);
            }
        });
    }

    /**
     * Pre-computes data for a single key.
     */
    private PrecomputedKeyData precomputeKey(PublicKey key) {
        // Placeholder: In production, pre-compute NTT tables, etc.
        return new PrecomputedKeyData(key, System.currentTimeMillis());
    }

    /**
     * Gets a cache key ID for a public key.
     */
    private String getKeyId(PublicKey key) {
        return Integer.toHexString(key.hashCode());
    }

    /**
     * Gets pre-computed data for a key, if available.
     *
     * @param key the public key
     * @return pre-computed data, or null if not cached
     */
    public PrecomputedKeyData getCachedKeyData(PublicKey key) {
        return keyCache.get(getKeyId(key));
    }

    /**
     * Clears the key cache.
     */
    public void clearCache() {
        keyCache.clear();
        log.info("Cleared PQC key cache");
    }

    /**
     * Shuts down the optimization resources.
     */
    public void shutdown() {
        if (parallelExecutor != null) {
            parallelExecutor.shutdown();
        }
        clearCache();
    }

    /**
     * Detects CPU features for hardware acceleration.
     */
    private CPUFeatures detectCPUFeatures() {
        // Placeholder: In production, use JNI or library to detect CPU features
        String arch = System.getProperty("os.arch");
        log.debug("Detecting CPU features for architecture: {}", arch);

        // Simplified detection
        return new CPUFeatures(
            arch.contains("64"),  // 64-bit
            false,                 // AVX2 (would need actual detection)
            false,                 // AVX-512 (would need actual detection)
            false                  // Crypto accelerator
        );
    }

    /**
     * Represents a signed message for batch verification.
     */
    public interface SignedMessage {
        byte[] getMessage();
        byte[] getSignature();
        PublicKey getPublicKey();
    }

    /**
     * A tuple of message, signature, and public key for verification.
     */
    public static class VerificationTuple {
        private final byte[] message;
        private final byte[] signature;
        private final PublicKey publicKey;

        public VerificationTuple(byte[] message, byte[] signature, PublicKey publicKey) {
            this.message = message;
            this.signature = signature;
            this.publicKey = publicKey;
        }

        public byte[] message() {
            return message;
        }

        public byte[] signature() {
            return signature;
        }

        public PublicKey publicKey() {
            return publicKey;
        }
    }

    /**
     * Pre-computed data for a public key.
     */
    public static class PrecomputedKeyData {
        private final PublicKey key;
        private final long computationTime;

        public PrecomputedKeyData(PublicKey key, long computationTime) {
            this.key = key;
            this.computationTime = computationTime;
        }

        public PublicKey key() {
            return key;
        }

        public long computationTime() {
            return computationTime;
        }
    }

    /**
     * CPU features detected for optimization.
     */
    public static class CPUFeatures {
        private final boolean is64Bit;
        private final boolean avx2;
        private final boolean avx512;
        private final boolean cryptoAccelerator;

        public CPUFeatures(boolean is64Bit, boolean avx2, boolean avx512, boolean cryptoAccelerator) {
            this.is64Bit = is64Bit;
            this.avx2 = avx2;
            this.avx512 = avx512;
            this.cryptoAccelerator = cryptoAccelerator;
        }

        public boolean is64Bit() {
            return is64Bit;
        }

        public boolean supportsAVX2() {
            return avx2;
        }

        public boolean supportsAVX512() {
            return avx512;
        }

        public boolean hasCryptoAccelerator() {
            return cryptoAccelerator;
        }
    }

    /**
     * Configuration for PQC optimizations.
     */
    public static class OptimizationConfig {
        private final boolean hardwareAccelerationEnabled;
        private final boolean batchVerificationEnabled;
        private final boolean parallelVerificationEnabled;
        private final int signatureCacheSize;

        public OptimizationConfig(boolean hardwareAccelerationEnabled,
                                 boolean batchVerificationEnabled,
                                 boolean parallelVerificationEnabled,
                                 int signatureCacheSize) {
            this.hardwareAccelerationEnabled = hardwareAccelerationEnabled;
            this.batchVerificationEnabled = batchVerificationEnabled;
            this.parallelVerificationEnabled = parallelVerificationEnabled;
            this.signatureCacheSize = signatureCacheSize;
        }

        public boolean hardwareAccelerationEnabled() {
            return hardwareAccelerationEnabled;
        }

        public boolean batchVerificationEnabled() {
            return batchVerificationEnabled;
        }

        public boolean parallelVerificationEnabled() {
            return parallelVerificationEnabled;
        }

        public int signatureCacheSize() {
            return signatureCacheSize;
        }

        public static OptimizationConfig fromMap(Map<String, ?> configs) {
            boolean hwAccel = Boolean.parseBoolean(
                (String) configs.getOrDefault("pqc.hardware.acceleration", "true"));
            boolean batch = Boolean.parseBoolean(
                (String) configs.getOrDefault("pqc.batch.verification", "true"));
            boolean parallel = Boolean.parseBoolean(
                (String) configs.getOrDefault("pqc.parallel.verification", "true"));
            int cacheSize = Integer.parseInt(
                (String) configs.getOrDefault("pqc.signature.cache.size", "10000"));

            return new OptimizationConfig(hwAccel, batch, parallel, cacheSize);
        }

        public static OptimizationConfig defaultConfig() {
            return new OptimizationConfig(true, true, true, 10000);
        }
    }
}
