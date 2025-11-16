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
package org.apache.kafka.common.security.pqc.protocol;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * Wire protocol message definitions for post-quantum cryptography.
 *
 * <p>These messages extend the Kafka protocol to support PQC algorithm
 * negotiation and encrypted message exchange.</p>
 */
public class PQCProtocolMessages {

    /**
     * Advertises cryptographic capabilities during handshake.
     *
     * <p>Clients and servers exchange this message to negotiate which
     * PQC algorithms to use for the connection.</p>
     */
    public static class CryptoCapabilities {
        private final List<String> classicalAlgorithms;
        private final List<String> pqcAlgorithms;
        private final boolean hybridModeSupported;
        private final int minSecurityLevel;

        public CryptoCapabilities(List<String> classicalAlgorithms,
                                 List<String> pqcAlgorithms,
                                 boolean hybridModeSupported,
                                 int minSecurityLevel) {
            this.classicalAlgorithms = new ArrayList<>(classicalAlgorithms);
            this.pqcAlgorithms = new ArrayList<>(pqcAlgorithms);
            this.hybridModeSupported = hybridModeSupported;
            this.minSecurityLevel = minSecurityLevel;
        }

        public List<String> classicalAlgorithms() {
            return classicalAlgorithms;
        }

        public List<String> pqcAlgorithms() {
            return pqcAlgorithms;
        }

        public boolean hybridModeSupported() {
            return hybridModeSupported;
        }

        public int minSecurityLevel() {
            return minSecurityLevel;
        }

        /**
         * Serializes to wire format.
         *
         * @return serialized bytes
         */
        public byte[] toBytes() {
            // Calculate size
            int size = 4; // classical count
            for (String alg : classicalAlgorithms) {
                size += 4 + alg.length();
            }
            size += 4; // pqc count
            for (String alg : pqcAlgorithms) {
                size += 4 + alg.length();
            }
            size += 1; // hybrid mode flag
            size += 4; // min security level

            ByteBuffer buffer = ByteBuffer.allocate(size);

            // Write classical algorithms
            buffer.putInt(classicalAlgorithms.size());
            for (String alg : classicalAlgorithms) {
                byte[] bytes = alg.getBytes();
                buffer.putInt(bytes.length);
                buffer.put(bytes);
            }

            // Write PQC algorithms
            buffer.putInt(pqcAlgorithms.size());
            for (String alg : pqcAlgorithms) {
                byte[] bytes = alg.getBytes();
                buffer.putInt(bytes.length);
                buffer.put(bytes);
            }

            // Write flags
            buffer.put((byte) (hybridModeSupported ? 1 : 0));
            buffer.putInt(minSecurityLevel);

            return buffer.array();
        }

        /**
         * Deserializes from wire format.
         *
         * @param bytes the serialized message
         * @return the deserialized capabilities
         */
        public static CryptoCapabilities fromBytes(byte[] bytes) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);

            // Read classical algorithms
            int classicalCount = buffer.getInt();
            List<String> classical = new ArrayList<>(classicalCount);
            for (int i = 0; i < classicalCount; i++) {
                int len = buffer.getInt();
                byte[] alg = new byte[len];
                buffer.get(alg);
                classical.add(new String(alg));
            }

            // Read PQC algorithms
            int pqcCount = buffer.getInt();
            List<String> pqc = new ArrayList<>(pqcCount);
            for (int i = 0; i < pqcCount; i++) {
                int len = buffer.getInt();
                byte[] alg = new byte[len];
                buffer.get(alg);
                pqc.add(new String(alg));
            }

            // Read flags
            boolean hybrid = buffer.get() != 0;
            int minLevel = buffer.getInt();

            return new CryptoCapabilities(classical, pqc, hybrid, minLevel);
        }
    }

    /**
     * Represents an encrypted message with PQC key exchange.
     *
     * <p>This message encapsulates the ciphertext along with key exchange
     * information and authentication tag.</p>
     */
    public static class EncryptedMessage {
        private final KeyExchange keyExchange;
        private final byte[] ciphertext;
        private final byte[] authTag;

        public EncryptedMessage(KeyExchange keyExchange, byte[] ciphertext, byte[] authTag) {
            this.keyExchange = keyExchange;
            this.ciphertext = ciphertext;
            this.authTag = authTag;
        }

        public KeyExchange keyExchange() {
            return keyExchange;
        }

        public byte[] ciphertext() {
            return ciphertext;
        }

        public byte[] authTag() {
            return authTag;
        }

        /**
         * Serializes to wire format.
         *
         * @return serialized bytes
         */
        public byte[] toBytes() {
            byte[] kexBytes = keyExchange.toBytes();
            ByteBuffer buffer = ByteBuffer.allocate(
                4 + kexBytes.length +
                4 + ciphertext.length +
                4 + authTag.length
            );

            buffer.putInt(kexBytes.length);
            buffer.put(kexBytes);
            buffer.putInt(ciphertext.length);
            buffer.put(ciphertext);
            buffer.putInt(authTag.length);
            buffer.put(authTag);

            return buffer.array();
        }

        /**
         * Deserializes from wire format.
         *
         * @param bytes the serialized message
         * @return the deserialized encrypted message
         */
        public static EncryptedMessage fromBytes(byte[] bytes) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);

            int kexLen = buffer.getInt();
            byte[] kexBytes = new byte[kexLen];
            buffer.get(kexBytes);
            KeyExchange kex = KeyExchange.fromBytes(kexBytes);

            int cipherLen = buffer.getInt();
            byte[] cipher = new byte[cipherLen];
            buffer.get(cipher);

            int tagLen = buffer.getInt();
            byte[] tag = new byte[tagLen];
            buffer.get(tag);

            return new EncryptedMessage(kex, cipher, tag);
        }
    }

    /**
     * Base class for key exchange messages.
     */
    public static abstract class KeyExchange {
        private final KeyExchangeType type;

        protected KeyExchange(KeyExchangeType type) {
            this.type = type;
        }

        public KeyExchangeType type() {
            return type;
        }

        public abstract byte[] toBytes();

        public static KeyExchange fromBytes(byte[] bytes) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            KeyExchangeType type = KeyExchangeType.values()[buffer.get()];

            switch (type) {
                case CLASSICAL:
                    return ClassicalKeyExchange.deserialize(buffer);
                case PQC:
                    return PQCKeyExchange.deserialize(buffer);
                case HYBRID:
                    return HybridKeyExchange.deserialize(buffer);
                default:
                    throw new IllegalArgumentException("Unknown key exchange type: " + type);
            }
        }
    }

    /**
     * Key exchange type discriminator.
     */
    public enum KeyExchangeType {
        CLASSICAL,
        PQC,
        HYBRID
    }

    /**
     * Classical (ECDHE) key exchange.
     */
    public static class ClassicalKeyExchange extends KeyExchange {
        private final byte[] publicKey;
        private final String algorithm;

        public ClassicalKeyExchange(byte[] publicKey, String algorithm) {
            super(KeyExchangeType.CLASSICAL);
            this.publicKey = publicKey;
            this.algorithm = algorithm;
        }

        public byte[] publicKey() {
            return publicKey;
        }

        public String algorithm() {
            return algorithm;
        }

        @Override
        public byte[] toBytes() {
            byte[] algBytes = algorithm.getBytes();
            ByteBuffer buffer = ByteBuffer.allocate(
                1 + 4 + algBytes.length + 4 + publicKey.length
            );
            buffer.put((byte) type().ordinal());
            buffer.putInt(algBytes.length);
            buffer.put(algBytes);
            buffer.putInt(publicKey.length);
            buffer.put(publicKey);
            return buffer.array();
        }

        static ClassicalKeyExchange deserialize(ByteBuffer buffer) {
            int algLen = buffer.getInt();
            byte[] algBytes = new byte[algLen];
            buffer.get(algBytes);
            String algorithm = new String(algBytes);

            int keyLen = buffer.getInt();
            byte[] publicKey = new byte[keyLen];
            buffer.get(publicKey);

            return new ClassicalKeyExchange(publicKey, algorithm);
        }
    }

    /**
     * PQC (Kyber) key exchange.
     */
    public static class PQCKeyExchange extends KeyExchange {
        private final byte[] publicKey;
        private final String algorithm;

        public PQCKeyExchange(byte[] publicKey, String algorithm) {
            super(KeyExchangeType.PQC);
            this.publicKey = publicKey;
            this.algorithm = algorithm;
        }

        public byte[] publicKey() {
            return publicKey;
        }

        public String algorithm() {
            return algorithm;
        }

        @Override
        public byte[] toBytes() {
            byte[] algBytes = algorithm.getBytes();
            ByteBuffer buffer = ByteBuffer.allocate(
                1 + 4 + algBytes.length + 4 + publicKey.length
            );
            buffer.put((byte) type().ordinal());
            buffer.putInt(algBytes.length);
            buffer.put(algBytes);
            buffer.putInt(publicKey.length);
            buffer.put(publicKey);
            return buffer.array();
        }

        static PQCKeyExchange deserialize(ByteBuffer buffer) {
            int algLen = buffer.getInt();
            byte[] algBytes = new byte[algLen];
            buffer.get(algBytes);
            String algorithm = new String(algBytes);

            int keyLen = buffer.getInt();
            byte[] publicKey = new byte[keyLen];
            buffer.get(publicKey);

            return new PQCKeyExchange(publicKey, algorithm);
        }
    }

    /**
     * Hybrid (Classical + PQC) key exchange.
     */
    public static class HybridKeyExchange extends KeyExchange {
        private final ClassicalKeyExchange classical;
        private final PQCKeyExchange pqc;

        public HybridKeyExchange(ClassicalKeyExchange classical, PQCKeyExchange pqc) {
            super(KeyExchangeType.HYBRID);
            this.classical = classical;
            this.pqc = pqc;
        }

        public ClassicalKeyExchange classical() {
            return classical;
        }

        public PQCKeyExchange pqc() {
            return pqc;
        }

        @Override
        public byte[] toBytes() {
            byte[] classicalBytes = classical.toBytes();
            byte[] pqcBytes = pqc.toBytes();
            ByteBuffer buffer = ByteBuffer.allocate(
                1 + 4 + classicalBytes.length + 4 + pqcBytes.length
            );
            buffer.put((byte) type().ordinal());
            buffer.putInt(classicalBytes.length);
            buffer.put(classicalBytes);
            buffer.putInt(pqcBytes.length);
            buffer.put(pqcBytes);
            return buffer.array();
        }

        static HybridKeyExchange deserialize(ByteBuffer buffer) {
            int classicalLen = buffer.getInt();
            byte[] classicalBytes = new byte[classicalLen];
            buffer.get(classicalBytes);
            ClassicalKeyExchange classical = ClassicalKeyExchange.deserialize(
                ByteBuffer.wrap(classicalBytes).position(1)
            );

            int pqcLen = buffer.getInt();
            byte[] pqcBytes = new byte[pqcLen];
            buffer.get(pqcBytes);
            PQCKeyExchange pqc = PQCKeyExchange.deserialize(
                ByteBuffer.wrap(pqcBytes).position(1)
            );

            return new HybridKeyExchange(classical, pqc);
        }
    }
}
