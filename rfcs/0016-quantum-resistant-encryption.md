# RFC-0016: Quantum-Resistant Encryption for Apache Kafka

**Authors:** Apache Kafka Security Team  
**Status:** Proposed  
**Created:** 2024-11-16  
**Discussion:** [KAFKA-XXXXX](https://issues.apache.org/jira/browse/KAFKA-XXXXX)

## Summary

This RFC proposes implementing quantum-resistant cryptographic algorithms in Apache Kafka to protect against future threats from quantum computers. The proposal includes NIST-standardized post-quantum algorithms, hybrid classical/quantum-resistant modes for backward compatibility, and a migration strategy that ensures data protected today remains secure against future quantum attacks.

## Motivation

Quantum computers pose an existential threat to current cryptographic systems. While large-scale quantum computers don't exist today, the "harvest now, decrypt later" attack means data encrypted today could be vulnerable in 5-10 years. Major organizations (Google, IBM, AWS) are already implementing post-quantum cryptography (PQC).

### Current Vulnerabilities

1. **RSA/ECDSA** - Broken by Shor's algorithm (quantum)
2. **AES-128** - Weakened to 64-bit security by Grover's algorithm
3. **SHA-256** - Weakened but still considered safe with larger output
4. **TLS 1.3** - Uses vulnerable key exchange (ECDHE)

### Use Cases

- **Financial Services**: Protecting long-lived transaction logs
- **Healthcare**: HIPAA compliance for decade-long retention
- **Government**: Classified data protection requirements
- **Telecommunications**: 5G/6G infrastructure security

## Detailed Design

### 1. Quantum-Resistant Algorithms

Implement NIST-standardized PQC algorithms:

```java
// New quantum-resistant crypto provider
public class QuantumResistantCryptoProvider implements CryptoProvider {
    
    // Key Encapsulation Mechanisms (KEMs)
    public enum PQCKeyExchange {
        KYBER_512(128),      // NIST Level 1 (AES-128 equivalent)
        KYBER_768(192),      // NIST Level 3 (AES-192 equivalent)  
        KYBER_1024(256);     // NIST Level 5 (AES-256 equivalent)
        
        private final int securityBits;
    }
    
    // Digital Signatures
    public enum PQCSignature {
        DILITHIUM_2(128),    // 2,420 byte signatures
        DILITHIUM_3(192),    // 3,293 byte signatures
        DILITHIUM_5(256),    // 4,595 byte signatures
        FALCON_512(128),     // 666 byte signatures (smaller)
        FALCON_1024(256);    // 1,280 byte signatures
        
        private final int securityBits;
    }
    
    // Symmetric encryption (quantum-resistant with larger keys)
    public enum PQCSymmetric {
        AES_256_GCM,         // Grover-resistant
        CHACHA20_POLY1305_256;
    }
}
```

### 2. Hybrid Cryptography Mode

Support both classical and quantum-resistant algorithms simultaneously:

```java
public class HybridTLSEngine {
    
    // Hybrid key exchange: Classical + PQC
    public KeyAgreement hybridKeyExchange() {
        // Combine ECDHE + Kyber for key derivation
        byte[] classicalSecret = performECDHE();
        byte[] pqcSecret = performKyber();
        
        // Concatenate and hash for final secret
        return KDF.deriveKey(
            concat(classicalSecret, pqcSecret),
            "Kafka-Hybrid-TLS-1.0"
        );
    }
    
    // Hybrid signatures: Sign with both algorithms
    public HybridSignature sign(byte[] data) {
        Signature classical = signECDSA(data);
        Signature pqc = signDilithium(data);
        return new HybridSignature(classical, pqc);
    }
}
```

### 3. Wire Protocol Changes

Extended handshake for algorithm negotiation:

```protobuf
message CryptoCapabilities {
    repeated string classical_algorithms = 1;
    repeated string pqc_algorithms = 2;
    bool hybrid_mode_supported = 3;
    int32 min_security_level = 4;  // NIST levels 1-5
}

message EncryptedMessage {
    oneof key_exchange {
        ClassicalKeyExchange classical = 1;
        PQCKeyExchange pqc = 2;
        HybridKeyExchange hybrid = 3;
    }
    bytes ciphertext = 4;
    bytes auth_tag = 5;
}
```

### 4. Storage Encryption

Quantum-resistant at-rest encryption:

```java
public class PQCStorageEngine {
    
    // Encrypt segments with quantum-resistant algorithms
    public EncryptedSegment encryptSegment(
        FileRecords records,
        PQCEncryptionKey key
    ) {
        // Use AES-256 (quantum-resistant against Grover)
        byte[] nonce = generateNonce();
        byte[] ciphertext = AES256GCM.encrypt(
            records.toByteBuffer(),
            key,
            nonce
        );
        
        // Sign with PQC signature
        byte[] signature = DILITHIUM.sign(
            ciphertext,
            privateKey
        );
        
        return new EncryptedSegment(
            ciphertext,
            nonce,
            signature,
            PQCAlgorithm.AES256_DILITHIUM3
        );
    }
}
```

### 5. Key Management

Quantum-safe key derivation and rotation:

```java
public class PQCKeyManager {
    
    // Quantum-resistant KDF
    public byte[] deriveKey(
        byte[] masterSecret,
        String context,
        int outputLength
    ) {
        // Use SHA3-512 (quantum-resistant)
        return KMAC256(
            masterSecret,
            context,
            outputLength,
            "Kafka-PQC-KDF"
        );
    }
    
    // Crypto-agile key rotation
    public void rotateKeys() {
        // Generate new PQC key pairs
        KeyPair kyberKP = KYBER.generateKeyPair(1024);
        KeyPair dilithiumKP = DILITHIUM.generateKeyPair(3);
        
        // Distribute via metadata
        controller.updateCryptoKeys(new PQCKeySet(
            kyberKP,
            dilithiumKP,
            System.currentTimeMillis()
        ));
    }
}
```

### 6. Configuration

Flexible security policies:

```properties
# Quantum-resistant security settings
security.protocol=QUANTUM_RESISTANT
pqc.mode=hybrid                      # hybrid|pqc-only|classical-only
pqc.key.exchange=KYBER_768           # Key exchange algorithm
pqc.signature=DILITHIUM_3            # Signature algorithm
pqc.min.security.level=3             # NIST Level 3 (192-bit)
pqc.backward.compatibility=true      # Support non-PQC clients

# Migration settings
pqc.migration.start.date=2025-01-01
pqc.migration.enforcement.date=2026-01-01
pqc.legacy.algorithm.sunset=2027-01-01

# Performance tuning
pqc.signature.cache.size=10000       # Cache validated signatures
pqc.parallel.verification=true       # Parallel signature verification
```

### 7. Migration Strategy

Phased rollout with backward compatibility:

```java
public class PQCMigrationController {
    
    enum MigrationPhase {
        PHASE_1_AWARENESS,    // Log PQC readiness
        PHASE_2_OPTIONAL,     // Support but don't require
        PHASE_3_PREFERRED,    // Prefer PQC when available
        PHASE_4_REQUIRED,     // Require for new connections
        PHASE_5_EXCLUSIVE     // PQC only, reject classical
    }
    
    public void handleConnection(ClientConnection conn) {
        MigrationPhase phase = getCurrentPhase();
        
        switch (phase) {
            case PHASE_1_AWARENESS:
                logPQCCapabilities(conn);
                useClassical(conn);
                break;
                
            case PHASE_2_OPTIONAL:
                if (conn.supportsPQC()) {
                    useHybrid(conn);
                } else {
                    useClassical(conn);
                }
                break;
                
            case PHASE_3_PREFERRED:
                if (conn.supportsPQC()) {
                    usePQCOnly(conn);
                } else {
                    warnAndUseClassical(conn);
                }
                break;
                
            case PHASE_4_REQUIRED:
                if (!conn.supportsPQC()) {
                    rejectConnection(conn, "PQC required");
                }
                usePQCOnly(conn);
                break;
        }
    }
}
```

### 8. Performance Optimizations

Minimize PQC overhead:

```java
public class PQCOptimizations {
    
    // Hardware acceleration
    public void enableHardwareAcceleration() {
        if (CPU.supportsAVX512()) {
            KYBER.useAVX512();
            DILITHIUM.useAVX512();
        }
        
        if (hasCryptoAccelerator()) {
            redirectToHardware();
        }
    }
    
    // Batch verification for signatures
    public boolean batchVerify(List<SignedMessage> messages) {
        // Dilithium supports batch verification
        return DILITHIUM.batchVerify(
            messages.stream()
                .map(m -> new VerificationTuple(
                    m.getMessage(),
                    m.getSignature(),
                    m.getPublicKey()
                ))
                .collect(Collectors.toList())
        );
    }
    
    // Pre-computation for frequently used keys
    public void precomputeKeyTables() {
        commonKeys.parallelStream().forEach(key -> {
            KYBER.precompute(key);
            dilithiumCache.put(key.getId(), 
                DILITHIUM.precompute(key));
        });
    }
}
```

## Drawbacks

1. **Performance Impact**
   - PQC signatures are 10-100x larger than ECDSA
   - Key generation is slower (especially for Dilithium)
   - ~20-30% throughput reduction in hybrid mode

2. **Storage Overhead**
   - Larger keys and signatures increase metadata size
   - 2-5x increase in authentication overhead

3. **Compatibility**
   - Older clients won't support PQC
   - Some hardware accelerators don't support PQC yet

4. **Maturity**
   - PQC algorithms are newer, less battle-tested
   - Potential for future vulnerabilities

## Alternatives

### Alternative 1: Wait and See
- **Pros**: Avoid early adoption risks
- **Cons**: Data harvested today vulnerable later

### Alternative 2: Hash-Based Signatures Only
- **Pros**: Well-understood, provably secure
- **Cons**: Very large signatures (tens of KB)

### Alternative 3: Lattice-Only Approach
- **Pros**: Single algorithm family
- **Cons**: All eggs in one basket

### Alternative 4: External Encryption Layer
- **Pros**: No Kafka changes needed
- **Cons**: No end-to-end security, complex key management

## Unresolved Questions

1. **Algorithm Selection**
   - Should we support multiple PQC algorithms or standardize on one?
   - How to handle algorithm deprecation?

2. **Migration Timeline**
   - When to start requiring PQC?
   - How long to support hybrid mode?

3. **Performance Targets**
   - Acceptable overhead for quantum resistance?
   - Should PQC be optional for non-sensitive data?

4. **Standards Alignment**
   - Follow NIST, ETSI, or both?
   - Wait for TLS 1.4 with built-in PQC?

5. **Hardware Dependencies**
   - Require CPU extensions for acceptable performance?
   - Support for hardware security modules (HSMs)?

## Implementation Plan

### Phase 1: Foundation (3 months)
- [ ] Integrate PQC libraries (liboqs, Bouncy Castle)
- [ ] Implement algorithm abstraction layer
- [ ] Add configuration framework

### Phase 2: Hybrid Mode (3 months)
- [ ] Implement hybrid TLS
- [ ] Update wire protocol
- [ ] Client compatibility layer

### Phase 3: Storage & Keys (2 months)
- [ ] Quantum-resistant storage encryption
- [ ] PQC key management
- [ ] Key rotation mechanisms

### Phase 4: Optimization (2 months)
- [ ] Hardware acceleration
- [ ] Batch operations
- [ ] Performance tuning

### Phase 5: Migration Tools (2 months)
- [ ] Migration controller
- [ ] Compatibility testing
- [ ] Documentation and tooling

## Metrics for Success

- **Security**: Pass NIST PQC validation tests
- **Performance**: < 30% overhead in hybrid mode
- **Compatibility**: 100% backward compatible
- **Adoption**: 50% of clusters PQC-ready within 1 year
- **Storage**: < 2x authentication overhead increase

## References

- [NIST Post-Quantum Cryptography](https://csrc.nist.gov/projects/post-quantum-cryptography)
- [IETF PQC Working Group](https://datatracker.ietf.org/wg/pquic/about/)
- [Cloudflare's PQC Implementation](https://blog.cloudflare.com/post-quantum-for-all/)
- [Google's PQC Migration](https://security.googleblog.com/2024/08/post-quantum-cryptography.html)
- [Open Quantum Safe Project](https://openquantumsafe.org/)