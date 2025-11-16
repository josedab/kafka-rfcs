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

/**
 * Post-Quantum Cryptography (PQC) implementation for Apache Kafka.
 *
 * <p>This package provides quantum-resistant cryptographic algorithms to protect
 * Apache Kafka against future threats from quantum computers. It implements
 * NIST-standardized post-quantum algorithms including Kyber (key encapsulation)
 * and Dilithium/Falcon (digital signatures).</p>
 *
 * <h2>Key Components:</h2>
 * <ul>
 *   <li>{@link org.apache.kafka.common.security.pqc.QuantumResistantCryptoProvider} -
 *       Core provider defining PQC algorithms</li>
 *   <li>{@link org.apache.kafka.common.security.pqc.HybridTLSEngine} -
 *       Hybrid classical+PQC TLS implementation</li>
 *   <li>{@link org.apache.kafka.common.security.pqc.PQCStorageEngine} -
 *       Quantum-resistant storage encryption</li>
 *   <li>{@link org.apache.kafka.common.security.pqc.PQCKeyManager} -
 *       Key management and rotation</li>
 *   <li>{@link org.apache.kafka.common.security.pqc.PQCMigrationController} -
 *       Phased migration strategy</li>
 *   <li>{@link org.apache.kafka.common.security.pqc.PQCOptimizations} -
 *       Performance optimizations</li>
 * </ul>
 *
 * <h2>Usage Example:</h2>
 * <pre>{@code
 * // Create PQC configuration
 * Map<String, Object> configs = new HashMap<>();
 * configs.put("pqc.mode", "hybrid");
 * configs.put("pqc.key.exchange", "KYBER-768");
 * configs.put("pqc.signature", "DILITHIUM-3");
 *
 * // Initialize components
 * PQCConfig config = PQCConfig.fromMap(configs);
 * HybridTLSEngine tlsEngine = new HybridTLSEngine(
 *     config.keyExchange(),
 *     config.signature()
 * );
 *
 * // Perform hybrid key exchange
 * KeyAgreement agreement = tlsEngine.hybridKeyExchange();
 * }</pre>
 *
 * <h2>Security Properties:</h2>
 * <ul>
 *   <li><b>Kyber-768:</b> NIST Level 3 security (~192-bit classical, ~128-bit quantum)</li>
 *   <li><b>Dilithium-3:</b> NIST Level 3 security (~192-bit classical)</li>
 *   <li><b>AES-256-GCM:</b> 128-bit quantum security (Grover-resistant)</li>
 * </ul>
 *
 * <h2>References:</h2>
 * <ul>
 *   <li><a href="https://csrc.nist.gov/projects/post-quantum-cryptography">
 *       NIST Post-Quantum Cryptography</a></li>
 *   <li><a href="https://openquantumsafe.org/">Open Quantum Safe Project</a></li>
 *   <li>RFC-0016: Quantum-Resistant Encryption for Apache Kafka</li>
 * </ul>
 *
 * @since 4.0.0
 */
package org.apache.kafka.common.security.pqc;
