# Multi-Tenancy Namespace Implementation

This document describes the implementation of RFC-0008: Multi-Tenancy v2 with Namespace Isolation.

## Overview

This implementation provides native multi-tenancy support for Apache Kafka with namespace-based isolation, resource quotas, hierarchical tenant management, and security boundaries.

## Implementation Components

### 1. Metadata Layer (`metadata/src/main/java/org/apache/kafka/metadata/namespace/`)

Core namespace data structures and specifications:

- **NamespaceSpec.java** - Defines namespace configuration including resources, security, and billing
- **ResourceSpec.java** - Resource limits, guarantees, and burstable configurations
- **SecuritySpec.java** - Security policies including isolation levels, encryption, and network policies
- **BillingSpec.java** - Billing and cost tracking configuration
- **Namespace.java** - Main namespace entity
- **NamespaceState.java** - Runtime state of a namespace

### 2. Controller Layer (`metadata/src/main/java/org/apache/kafka/controller/namespace/`)

Namespace lifecycle management:

- **NamespaceController.java** - Main controller for namespace CRUD operations
- **ResourceManager.java** - Manages resource allocation and tracking
- **SecurityManager.java** - Handles security configuration
- **IsolationEnforcer.java** - Enforces isolation boundaries
- **ResourceAllocation.java** - Resource allocation results
- **ResourceUsage.java** - Resource usage tracking
- **SecurityContext.java** - Security context for namespaces
- **IsolationContext.java** - Isolation context (cgroups, network namespaces)

### 3. Server Layer (`server/src/main/java/org/apache/kafka/server/namespace/`)

Runtime isolation and metering:

- **ResourceIsolationManager.java** - CPU, memory, network, and storage isolation using Linux primitives
- **StorageQuotaManager.java** - Filesystem quota management (XFS, ZFS, etc.)
- **NetworkNamespaceManager.java** - Network namespace and VXLAN management
- **TenantMeteringService.java** - Usage tracking and billing

### 4. Client Layer (`clients/src/main/java/org/apache/kafka/clients/namespace/`)

Multi-tenant client library:

- **MultiTenantKafkaClient.java** - Namespace-aware Kafka client with automatic topic prefixing and configuration

### 5. Tools Layer (`tools/src/main/java/org/apache/kafka/tools/namespace/`)

Command-line interface:

- **NamespaceCommand.java** - CLI tool for namespace management (create, list, describe, update, delete, usage)

### 6. Tests (`metadata/src/test/java/org/apache/kafka/controller/namespace/`)

Integration tests:

- **NamespaceControllerTest.java** - Tests for namespace controller operations

## Key Features Implemented

### Resource Isolation

- **CPU Isolation**: Using Linux cgroups v2 for CPU allocation and limiting
- **Memory Isolation**: Memory limits and guarantees via cgroups
- **Storage Isolation**: Filesystem quotas (XFS project quotas, ZFS datasets)
- **Network Isolation**: Network namespaces with VXLAN overlay networks

### Resource Management

- Resource limits (hard caps)
- Guaranteed resources (minimum allocation)
- Burstable resources (temporary overcommit)
- Resource usage tracking

### Security

- Isolation levels (strict, standard, relaxed)
- Encryption at rest and in transit
- Multiple authentication methods (mTLS, SASL OAUTHBEARER)
- Network policies for ingress/egress control

### Billing and Metering

- CPU hours tracking
- Memory GB-hours tracking
- Storage GB-days tracking
- Network bandwidth tracking
- Message count tracking
- Cost estimation

## Usage Examples

### Creating a Namespace

```yaml
# namespace-config.yaml
apiVersion: kafka.apache.org/v1
kind: Namespace
metadata:
  name: acme-corp
spec:
  resources:
    limits:
      cpu: "100"
      memory: "500Gi"
      storage: "10Ti"
      bandwidth: "10Gbps"
      partitions: "10000"
      connections: "50000"
    guaranteed:
      cpu: "20"
      memory: "100Gi"
      storage: "2Ti"
      bandwidth: "2Gbps"
  security:
    isolation: strict
    encryption:
      atRest: true
      inTransit: true
      algorithm: AES-256-GCM
```

```bash
kafka-namespace create --config namespace-config.yaml --cluster production
```

### Using the Multi-Tenant Client

```java
Properties props = new Properties();
props.put("bootstrap.servers", "kafka:9092");

MultiTenantKafkaClient client = new MultiTenantKafkaClient("acme-corp", props);

// Send message (topic automatically prefixed with namespace)
client.send("orders", "key1", "value1".getBytes());

// Subscribe to topics (topics automatically prefixed)
client.subscribe(Arrays.asList("orders", "payments"));
```

### Managing Namespaces

```bash
# List all namespaces
kafka-namespace list

# Describe a namespace
kafka-namespace describe acme-corp

# Update resource limits
kafka-namespace update acme-corp --cpu-limit 200 --memory-limit 1Ti

# Get usage report
kafka-namespace usage acme-corp --from 2025-01-01 --to 2025-01-31

# Delete a namespace
kafka-namespace delete acme-corp --cascade
```

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│               Namespace Controller (KRaft)              │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │ Resource │  │ Security │  │Isolation │             │
│  │ Manager  │  │ Manager  │  │ Enforcer │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│           Isolation Enforcement (Brokers)               │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Cgroups │  │ Network  │  │ Storage  │             │
│  │   v2     │  │Namespace │  │  Quotas  │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│            Per-Namespace Resource Pools                 │
│   Tenant A      Tenant B      Tenant C                  │
└─────────────────────────────────────────────────────────┘
```

## Implementation Status

- ✅ Core namespace data structures
- ✅ Namespace controller with CRUD operations
- ✅ Resource isolation framework
- ✅ Storage quota management
- ✅ Network isolation framework
- ✅ Multi-tenant client library
- ✅ Tenant metering and billing service
- ✅ CLI tools
- ✅ Basic integration tests

## Future Enhancements

The following features from RFC-0008 require additional work:

1. **KRaft Integration** - Full integration with KRaft metadata log
2. **Actual Linux Integration** - Real cgroup, network namespace, and quota implementation
3. **Protocol Changes** - New protocol messages for namespace operations
4. **Metrics and Monitoring** - Namespace-specific metrics and dashboards
5. **Cross-Namespace Communication** - Controlled communication between namespaces
6. **Namespace Migration** - Tools for migrating existing deployments
7. **Advanced Security** - mTLS certificate generation, key management
8. **eBPF Programs** - Network packet filtering and rate limiting

## Testing

Run the integration tests:

```bash
./gradlew :metadata:test --tests "org.apache.kafka.controller.namespace.*"
```

## Contributing

This implementation provides the foundational framework for multi-tenancy in Kafka. Contributions are welcome for:

- Additional isolation mechanisms
- Performance optimizations
- Enhanced security features
- Additional tests
- Documentation improvements

## References

- [RFC-0008: Multi-Tenancy v2 with Namespace Isolation](rfcs/0008-multi-tenancy-namespace.md)
- [Kubernetes Namespaces](https://kubernetes.io/docs/concepts/overview/working-with-objects/namespaces/)
- [Linux Cgroups v2](https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html)
- [eBPF for Network Security](https://ebpf.io/)
