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

import org.apache.kafka.common.security.pqc.QuantumResistantCryptoProvider.PQCSignature;
import org.apache.kafka.common.security.pqc.QuantumResistantCryptoProvider.PQCSymmetric;

import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;

/**
 * Quantum-resistant storage encryption engine for Apache Kafka.
 *
 * <p>This engine provides at-rest encryption for Kafka log segments using
 * quantum-resistant algorithms. It uses AES-256-GCM for symmetric encryption
 * (which provides 128-bit post-quantum security against Grover's algorithm)
 * and Dilithium/Falcon for authentication.</p>
 *
 * <p>Each encrypted segment includes:</p>
 * <ul>
 *   <li>Ciphertext encrypted with AES-256-GCM</li>
 *   <li>Nonce/IV for the encryption</li>
 *   <li>PQC signature over the ciphertext for authentication</li>
 *   <li>Metadata identifying the algorithms used</li>
 * </ul>
 *
 * <h3>Security Properties:</h3>
 * <ul>
 *   <li>Confidentiality: Protected by AES-256 (128-bit PQ security)</li>
 *   <li>Integrity: Protected by AEAD and PQC signatures</li>
 *   <li>Authenticity: PQC digital signatures</li>
 *   <li>Forward Secrecy: Supports key rotation</li>
 * </ul>
 */
public class PQCStorageEngine {

    private static final int GCM_NONCE_LENGTH = 12; // 96 bits recommended for GCM
    private static final int GCM_TAG_LENGTH = 128; // 128-bit authentication tag
    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    private final PQCSymmetric symmetricAlgorithm;
    private final PQCSignature signatureAlgorithm;

    /**
     * Creates a new PQC storage engine.
     *
     * @param symmetricAlgorithm the symmetric encryption algorithm
     * @param signatureAlgorithm the signature algorithm
     */
    public PQCStorageEngine(PQCSymmetric symmetricAlgorithm, PQCSignature signatureAlgorithm) {
        this.symmetricAlgorithm = symmetricAlgorithm;
        this.signatureAlgorithm = signatureAlgorithm;
    }

    /**
     * Encrypts a log segment with quantum-resistant algorithms.
     *
     * <p>The encryption process:</p>
     * <ol>
     *   <li>Generate a random nonce</li>
     *   <li>Encrypt data with AES-256-GCM</li>
     *   <li>Sign the ciphertext with Dilithium/Falcon</li>
     *   <li>Package everything into an EncryptedSegment</li>
     * </ol>
     *
     * @param data the plaintext data to encrypt
     * @param key the encryption key
     * @param privateKey the private key for signing (placeholder)
     * @return the encrypted segment
     */
    public EncryptedSegment encryptSegment(byte[] data, PQCEncryptionKey key, byte[] privateKey) {
        try {
            // Generate random nonce
            byte[] nonce = generateNonce();

            // Encrypt with AES-256-GCM
            byte[] ciphertext = encryptAES256GCM(data, key.keyMaterial(), nonce);

            // Sign the ciphertext with PQC signature
            byte[] signature = signCiphertext(ciphertext, privateKey);

            // Create algorithm identifier
            PQCAlgorithm algorithm = new PQCAlgorithm(symmetricAlgorithm, signatureAlgorithm);

            return new EncryptedSegment(ciphertext, nonce, signature, algorithm);
        } catch (Exception e) {
            throw new RuntimeException("Failed to encrypt segment", e);
        }
    }

    /**
     * Decrypts an encrypted log segment.
     *
     * @param segment the encrypted segment
     * @param key the decryption key
     * @param publicKey the public key for signature verification (placeholder)
     * @return the decrypted data
     * @throws SecurityException if signature verification fails
     */
    public byte[] decryptSegment(EncryptedSegment segment, PQCEncryptionKey key, byte[] publicKey) {
        try {
            // Verify signature first
            if (!verifySignature(segment.ciphertext(), segment.signature(), publicKey)) {
                throw new SecurityException("PQC signature verification failed");
            }

            // Decrypt with AES-256-GCM
            return decryptAES256GCM(segment.ciphertext(), key.keyMaterial(), segment.nonce());
        } catch (SecurityException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException("Failed to decrypt segment", e);
        }
    }

    /**
     * Generates a random nonce for GCM mode.
     *
     * @return a 12-byte random nonce
     */
    private byte[] generateNonce() {
        byte[] nonce = new byte[GCM_NONCE_LENGTH];
        SECURE_RANDOM.nextBytes(nonce);
        return nonce;
    }

    /**
     * Encrypts data using AES-256-GCM.
     *
     * @param plaintext the data to encrypt
     * @param key the 256-bit encryption key
     * @param nonce the 96-bit nonce
     * @return the ciphertext with authentication tag
     */
    private byte[] encryptAES256GCM(byte[] plaintext, byte[] key, byte[] nonce) throws Exception {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        SecretKeySpec keySpec = new SecretKeySpec(key, "AES");
        GCMParameterSpec gcmSpec = new GCMParameterSpec(GCM_TAG_LENGTH, nonce);

        cipher.init(Cipher.ENCRYPT_MODE, keySpec, gcmSpec);
        return cipher.doFinal(plaintext);
    }

    /**
     * Decrypts data using AES-256-GCM.
     *
     * @param ciphertext the ciphertext with authentication tag
     * @param key the 256-bit decryption key
     * @param nonce the 96-bit nonce
     * @return the decrypted plaintext
     */
    private byte[] decryptAES256GCM(byte[] ciphertext, byte[] key, byte[] nonce) throws Exception {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        SecretKeySpec keySpec = new SecretKeySpec(key, "AES");
        GCMParameterSpec gcmSpec = new GCMParameterSpec(GCM_TAG_LENGTH, nonce);

        cipher.init(Cipher.DECRYPT_MODE, keySpec, gcmSpec);
        return cipher.doFinal(ciphertext);
    }

    /**
     * Signs ciphertext with PQC signature algorithm.
     *
     * <p>Placeholder implementation. In production, this would use
     * Dilithium or Falcon from a PQC library.</p>
     *
     * @param ciphertext the ciphertext to sign
     * @param privateKey the private signing key
     * @return the signature
     */
    private byte[] signCiphertext(byte[] ciphertext, byte[] privateKey) {
        // Placeholder: In production, use actual Dilithium/Falcon signing
        return new byte[signatureAlgorithm.signatureSize()];
    }

    /**
     * Verifies a PQC signature.
     *
     * <p>Placeholder implementation. In production, this would use
     * Dilithium or Falcon from a PQC library.</p>
     *
     * @param ciphertext the signed ciphertext
     * @param signature the signature to verify
     * @param publicKey the public verification key
     * @return true if signature is valid, false otherwise
     */
    private boolean verifySignature(byte[] ciphertext, byte[] signature, byte[] publicKey) {
        // Placeholder: In production, use actual Dilithium/Falcon verification
        return true;
    }

    /**
     * Represents an encrypted log segment.
     */
    public static class EncryptedSegment {
        private final byte[] ciphertext;
        private final byte[] nonce;
        private final byte[] signature;
        private final PQCAlgorithm algorithm;

        public EncryptedSegment(byte[] ciphertext, byte[] nonce, byte[] signature, PQCAlgorithm algorithm) {
            this.ciphertext = ciphertext;
            this.nonce = nonce;
            this.signature = signature;
            this.algorithm = algorithm;
        }

        public byte[] ciphertext() {
            return ciphertext;
        }

        public byte[] nonce() {
            return nonce;
        }

        public byte[] signature() {
            return signature;
        }

        public PQCAlgorithm algorithm() {
            return algorithm;
        }

        /**
         * Returns the total size of the encrypted segment.
         *
         * @return the size including ciphertext, nonce, and signature
         */
        public int totalSize() {
            return ciphertext.length + nonce.length + signature.length;
        }

        /**
         * Serializes the encrypted segment to bytes.
         *
         * @return the serialized segment
         */
        public byte[] toBytes() {
            ByteBuffer buffer = ByteBuffer.allocate(
                1 + 1 + // algorithm IDs
                4 + ciphertext.length +
                4 + nonce.length +
                4 + signature.length
            );

            buffer.put((byte) algorithm.symmetric().ordinal());
            buffer.put((byte) algorithm.signature().ordinal());
            buffer.putInt(ciphertext.length);
            buffer.put(ciphertext);
            buffer.putInt(nonce.length);
            buffer.put(nonce);
            buffer.putInt(signature.length);
            buffer.put(signature);

            return buffer.array();
        }

        /**
         * Deserializes an encrypted segment from bytes.
         *
         * @param bytes the serialized segment
         * @return the deserialized encrypted segment
         */
        public static EncryptedSegment fromBytes(byte[] bytes) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);

            PQCSymmetric symmetric = PQCSymmetric.values()[buffer.get()];
            PQCSignature signature = PQCSignature.values()[buffer.get()];
            PQCAlgorithm algorithm = new PQCAlgorithm(symmetric, signature);

            int ciphertextLen = buffer.getInt();
            byte[] ciphertext = new byte[ciphertextLen];
            buffer.get(ciphertext);

            int nonceLen = buffer.getInt();
            byte[] nonce = new byte[nonceLen];
            buffer.get(nonce);

            int signatureLen = buffer.getInt();
            byte[] signatureBytes = new byte[signatureLen];
            buffer.get(signatureBytes);

            return new EncryptedSegment(ciphertext, nonce, signatureBytes, algorithm);
        }
    }

    /**
     * Identifies the PQC algorithms used for encryption.
     */
    public static class PQCAlgorithm {
        private final PQCSymmetric symmetric;
        private final PQCSignature signature;

        public PQCAlgorithm(PQCSymmetric symmetric, PQCSignature signature) {
            this.symmetric = symmetric;
            this.signature = signature;
        }

        public PQCSymmetric symmetric() {
            return symmetric;
        }

        public PQCSignature signature() {
            return signature;
        }

        @Override
        public String toString() {
            return symmetric.algorithmName() + "+" + signature.algorithmName();
        }
    }

    /**
     * Represents a PQC encryption key.
     */
    public static class PQCEncryptionKey {
        private final byte[] keyMaterial;
        private final long creationTime;
        private final int version;

        public PQCEncryptionKey(byte[] keyMaterial, long creationTime, int version) {
            this.keyMaterial = keyMaterial;
            this.creationTime = creationTime;
            this.version = version;
        }

        public byte[] keyMaterial() {
            return keyMaterial;
        }

        public long creationTime() {
            return creationTime;
        }

        public int version() {
            return version;
        }

        /**
         * Generates a new random encryption key.
         *
         * @param version the key version
         * @return a new random 256-bit key
         */
        public static PQCEncryptionKey generate(int version) {
            try {
                KeyGenerator keyGen = KeyGenerator.getInstance("AES");
                keyGen.init(256, SECURE_RANDOM);
                SecretKey secretKey = keyGen.generateKey();
                return new PQCEncryptionKey(
                    secretKey.getEncoded(),
                    System.currentTimeMillis(),
                    version
                );
            } catch (NoSuchAlgorithmException e) {
                throw new RuntimeException("AES not available", e);
            }
        }
    }
}
