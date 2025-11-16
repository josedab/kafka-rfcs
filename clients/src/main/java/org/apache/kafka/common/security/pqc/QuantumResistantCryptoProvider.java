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

import java.util.Map;

/**
 * Quantum-resistant cryptographic provider for Apache Kafka.
 *
 * <p>This provider implements NIST-standardized post-quantum cryptography (PQC) algorithms
 * to protect against future threats from quantum computers. It supports:</p>
 * <ul>
 *   <li>Key Encapsulation Mechanisms (KEMs) using Kyber</li>
 *   <li>Digital Signatures using Dilithium and Falcon</li>
 *   <li>Quantum-resistant symmetric encryption</li>
 * </ul>
 *
 * <p>The provider supports hybrid mode, combining classical and quantum-resistant
 * algorithms for backward compatibility during migration.</p>
 *
 * @see <a href="https://csrc.nist.gov/projects/post-quantum-cryptography">NIST PQC</a>
 */
public class QuantumResistantCryptoProvider {

    /**
     * Key Encapsulation Mechanisms (KEMs) for quantum-resistant key exchange.
     * Based on NIST-standardized Kyber algorithm.
     */
    public enum PQCKeyExchange {
        /**
         * Kyber-512: NIST Level 1 security (equivalent to AES-128).
         * Smallest key size, fastest performance, suitable for moderate security needs.
         */
        KYBER_512("KYBER-512", 128, 800, 768),

        /**
         * Kyber-768: NIST Level 3 security (equivalent to AES-192).
         * Recommended for most applications, balanced security and performance.
         */
        KYBER_768("KYBER-768", 192, 1184, 1088),

        /**
         * Kyber-1024: NIST Level 5 security (equivalent to AES-256).
         * Maximum security, larger keys and slower performance.
         */
        KYBER_1024("KYBER-1024", 256, 1568, 1568);

        private final String algorithmName;
        private final int securityBits;
        private final int publicKeySize;
        private final int ciphertextSize;

        PQCKeyExchange(String algorithmName, int securityBits, int publicKeySize, int ciphertextSize) {
            this.algorithmName = algorithmName;
            this.securityBits = securityBits;
            this.publicKeySize = publicKeySize;
            this.ciphertextSize = ciphertextSize;
        }

        public String algorithmName() {
            return algorithmName;
        }

        public int securityBits() {
            return securityBits;
        }

        public int publicKeySize() {
            return publicKeySize;
        }

        public int ciphertextSize() {
            return ciphertextSize;
        }

        public static PQCKeyExchange fromString(String name) {
            for (PQCKeyExchange kex : values()) {
                if (kex.algorithmName.equalsIgnoreCase(name)) {
                    return kex;
                }
            }
            throw new IllegalArgumentException("Unknown PQC key exchange algorithm: " + name);
        }
    }

    /**
     * Digital signature algorithms resistant to quantum attacks.
     * Supports both Dilithium (larger signatures) and Falcon (smaller signatures).
     */
    public enum PQCSignature {
        /**
         * Dilithium-2: NIST Level 2 security (~128-bit).
         * Signature size: ~2,420 bytes. Faster signing than Falcon.
         */
        DILITHIUM_2("DILITHIUM-2", 128, 2420, 1312),

        /**
         * Dilithium-3: NIST Level 3 security (~192-bit).
         * Signature size: ~3,293 bytes. Recommended for most use cases.
         */
        DILITHIUM_3("DILITHIUM-3", 192, 3293, 1952),

        /**
         * Dilithium-5: NIST Level 5 security (~256-bit).
         * Signature size: ~4,595 bytes. Maximum security level.
         */
        DILITHIUM_5("DILITHIUM-5", 256, 4595, 2592),

        /**
         * Falcon-512: NIST Level 1 security (~128-bit).
         * Signature size: ~666 bytes. Smaller signatures than Dilithium.
         */
        FALCON_512("FALCON-512", 128, 666, 897),

        /**
         * Falcon-1024: NIST Level 5 security (~256-bit).
         * Signature size: ~1,280 bytes. Compact signatures with high security.
         */
        FALCON_1024("FALCON-1024", 256, 1280, 1793);

        private final String algorithmName;
        private final int securityBits;
        private final int signatureSize;
        private final int publicKeySize;

        PQCSignature(String algorithmName, int securityBits, int signatureSize, int publicKeySize) {
            this.algorithmName = algorithmName;
            this.securityBits = securityBits;
            this.signatureSize = signatureSize;
            this.publicKeySize = publicKeySize;
        }

        public String algorithmName() {
            return algorithmName;
        }

        public int securityBits() {
            return securityBits;
        }

        public int signatureSize() {
            return signatureSize;
        }

        public int publicKeySize() {
            return publicKeySize;
        }

        public static PQCSignature fromString(String name) {
            for (PQCSignature sig : values()) {
                if (sig.algorithmName.equalsIgnoreCase(name)) {
                    return sig;
                }
            }
            throw new IllegalArgumentException("Unknown PQC signature algorithm: " + name);
        }
    }

    /**
     * Symmetric encryption algorithms with quantum resistance.
     * These algorithms resist Grover's quantum algorithm by using larger key sizes.
     */
    public enum PQCSymmetric {
        /**
         * AES-256-GCM: Resistant to Grover's algorithm.
         * Provides 128-bit post-quantum security (256-bit classical key).
         */
        AES_256_GCM("AES-256-GCM", 256, 128),

        /**
         * ChaCha20-Poly1305 with 256-bit keys.
         * Alternative to AES, better software performance on non-AES-NI hardware.
         */
        CHACHA20_POLY1305_256("CHACHA20-POLY1305-256", 256, 128);

        private final String algorithmName;
        private final int keySize;
        private final int postQuantumSecurityBits;

        PQCSymmetric(String algorithmName, int keySize, int postQuantumSecurityBits) {
            this.algorithmName = algorithmName;
            this.keySize = keySize;
            this.postQuantumSecurityBits = postQuantumSecurityBits;
        }

        public String algorithmName() {
            return algorithmName;
        }

        public int keySize() {
            return keySize;
        }

        public int postQuantumSecurityBits() {
            return postQuantumSecurityBits;
        }

        public static PQCSymmetric fromString(String name) {
            for (PQCSymmetric sym : values()) {
                if (sym.algorithmName.equalsIgnoreCase(name)) {
                    return sym;
                }
            }
            throw new IllegalArgumentException("Unknown PQC symmetric algorithm: " + name);
        }
    }

    /**
     * Configuration for the quantum-resistant crypto provider.
     */
    public static class PQCConfig {
        private final PQCKeyExchange keyExchange;
        private final PQCSignature signature;
        private final PQCSymmetric symmetric;
        private final boolean hybridMode;
        private final int minSecurityLevel;

        public PQCConfig(PQCKeyExchange keyExchange, PQCSignature signature,
                        PQCSymmetric symmetric, boolean hybridMode, int minSecurityLevel) {
            this.keyExchange = keyExchange;
            this.signature = signature;
            this.symmetric = symmetric;
            this.hybridMode = hybridMode;
            this.minSecurityLevel = minSecurityLevel;
        }

        public PQCKeyExchange keyExchange() {
            return keyExchange;
        }

        public PQCSignature signature() {
            return signature;
        }

        public PQCSymmetric symmetric() {
            return symmetric;
        }

        public boolean hybridMode() {
            return hybridMode;
        }

        public int minSecurityLevel() {
            return minSecurityLevel;
        }

        public static PQCConfig fromMap(Map<String, ?> configs) {
            PQCKeyExchange kex = PQCKeyExchange.fromString(
                (String) configs.getOrDefault("pqc.key.exchange", "KYBER-768"));
            PQCSignature sig = PQCSignature.fromString(
                (String) configs.getOrDefault("pqc.signature", "DILITHIUM-3"));
            PQCSymmetric sym = PQCSymmetric.fromString(
                (String) configs.getOrDefault("pqc.symmetric", "AES-256-GCM"));
            boolean hybrid = Boolean.parseBoolean(
                (String) configs.getOrDefault("pqc.hybrid.mode", "true"));
            int minLevel = Integer.parseInt(
                (String) configs.getOrDefault("pqc.min.security.level", "3"));

            return new PQCConfig(kex, sig, sym, hybrid, minLevel);
        }
    }
}
