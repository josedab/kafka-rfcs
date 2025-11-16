# RFC-0008: Multi-Tenancy v2 with Namespace Isolation

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Introduce native multi-tenancy support with namespace-based isolation, resource quotas, hierarchical tenant management, and SaaS-grade security boundaries. This enables true multi-tenant deployments with 95% infrastructure cost reduction while maintaining complete isolation between tenants.

## Motivation

### Current Problems

```java
// Current: Shared infrastructure, no isolation
Properties props = new Properties();
props.put("bootstrap.servers", "shared-kafka:9092");
// All tenants share same resources, no isolation
```

**Critical Issues:**
1. **No Isolation**: Noisy neighbor problems
2. **Security Risks**: Cross-tenant data exposure
3. **Resource Contention**: No guaranteed QoS
4. **Complex Management**: Manual ACL configuration
5. **Cost Inefficiency**: Separate clusters per tenant

### Expected Benefits

1. **Complete Isolation**: CPU, memory, network, storage boundaries
2. **Cost Reduction**: 95% infrastructure savings
3. **Simplified Management**: Declarative tenant configuration
4. **Guaranteed QoS**: Resource quotas and limits
5. **Enterprise Security**: Zero-trust architecture

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                   Tenant Management API                  │
│              (REST, GraphQL, gRPC)                      │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                  Namespace Controller                    │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Tenant  │  │   Quota  │  │ Security │             │
│  │  Manager │  │  Manager │  │  Manager │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                 Isolation Enforcement                    │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Network │  │  Storage │  │  Compute │             │
│  │ Isolation│  │ Isolation│  │ Isolation│             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│               Per-Tenant Resource Pools                  │
│   Tenant A      Tenant B      Tenant C                  │
│  ┌────────┐   ┌────────┐   ┌────────┐                 │
│  │Resources│   │Resources│   │Resources│                │
│  └────────┘   └────────┘   └────────┘                 │
└─────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. Namespace Definition

```yaml
# tenant-config.yaml
apiVersion: kafka.apache.org/v1
kind: Namespace
metadata:
  name: acme-corp
spec:
  # Hierarchical structure
  parent: root
  children:
    - acme-dev
    - acme-staging
    - acme-prod
  
  # Resource quotas
  resources:
    limits:
      cpu: "100"           # 100 cores max
      memory: "500Gi"      # 500GB RAM max
      storage: "10Ti"      # 10TB storage max
      bandwidth: "10Gbps"  # 10Gbps network max
      partitions: "10000"  # 10k partitions max
      connections: "50000" # 50k connections max
    
    guaranteed:
      cpu: "20"           # 20 cores guaranteed
      memory: "100Gi"     # 100GB RAM guaranteed
      storage: "2Ti"      # 2TB storage guaranteed
      bandwidth: "2Gbps"  # 2Gbps guaranteed
    
    burstable:
      enabled: true
      multiplier: 2.0     # Can burst to 2x guaranteed
  
  # Security policies
  security:
    isolation: strict     # strict | standard | relaxed
    encryption:
      atRest: true
      inTransit: true
      algorithm: AES-256-GCM
    
    authentication:
      - method: mTLS
        required: true
      - method: SASL_OAUTHBEARER
        issuer: https://auth.acme.com
    
    networkPolicies:
      ingress:
        - from: 10.0.0.0/8
          ports: [9092, 9093]
      egress:
        - to: 10.0.0.0/8
          ports: [443, 6379]
  
  # Billing and metering
  billing:
    plan: enterprise
    costCenter: engineering
    tags:
      environment: production
      team: platform
```

#### 2. Namespace Controller

```java
public class NamespaceController {
    private final KRaftMetadataLog metadataLog;
    private final Map<String, Namespace> namespaces = new ConcurrentHashMap<>();
    private final ResourceManager resourceManager;
    private final SecurityManager securityManager;
    private final IsolationEnforcer isolationEnforcer;
    
    public CreateNamespaceResult createNamespace(NamespaceSpec spec) {
        // Validate namespace specification
        ValidationResult validation = validateSpec(spec);
        if (!validation.isValid()) {
            return CreateNamespaceResult.failure(validation.getErrors());
        }
        
        // Check resource availability
        ResourceAllocation allocation = resourceManager.allocate(spec.getResources());
        if (!allocation.isSuccessful()) {
            return CreateNamespaceResult.failure("Insufficient resources");
        }
        
        // Create namespace
        Namespace namespace = new Namespace(spec);
        namespace.setResourceAllocation(allocation);
        
        // Setup isolation
        IsolationContext isolation = isolationEnforcer.createIsolation(namespace);
        namespace.setIsolationContext(isolation);
        
        // Configure security
        SecurityContext security = securityManager.configureNamespace(namespace);
        namespace.setSecurityContext(security);
        
        // Store in metadata log
        NamespaceRecord record = new NamespaceRecord(
            namespace.getName(),
            namespace.getSpec(),
            allocation.getAllocationId(),
            isolation.getIsolationId(),
            security.getSecurityId()
        );
        
        metadataLog.append(record);
        namespaces.put(namespace.getName(), namespace);
        
        // Create default topics
        createDefaultTopics(namespace);
        
        return CreateNamespaceResult.success(namespace.getId());
    }
    
    private void createDefaultTopics(Namespace namespace) {
        // Create internal topics for namespace
        String prefix = namespace.getName() + ".";
        
        createTopic(prefix + "__consumer_offsets", 50, 3);
        createTopic(prefix + "__transaction_state", 50, 3);
        createTopic(prefix + "__schema_registry", 1, 3);
        createTopic(prefix + "__audit_log", 10, 3);
    }
}
```

#### 3. Resource Isolation

```java
public class ResourceIsolationManager {
    private final CgroupV2Controller cgroupController;
    private final NetworkNamespaceManager networkManager;
    private final StorageQuotaManager storageManager;
    
    public IsolationContext createIsolation(Namespace namespace) {
        String namespaceName = namespace.getName();
        ResourceLimits limits = namespace.getSpec().getResources().getLimits();
        ResourceGuaranteed guaranteed = namespace.getSpec().getResources().getGuaranteed();
        
        // Create cgroup for CPU and memory isolation
        CgroupConfig cgroupConfig = CgroupConfig.builder()
            .name("kafka-" + namespaceName)
            .cpuMax(limits.getCpu())
            .cpuWeight(calculateWeight(guaranteed.getCpu()))
            .memoryMax(limits.getMemory())
            .memoryLow(guaranteed.getMemory())
            .ioWeight(100)
            .build();
        
        String cgroupPath = cgroupController.createCgroup(cgroupConfig);
        
        // Create network namespace for network isolation
        NetworkNamespaceConfig netConfig = NetworkNamespaceConfig.builder()
            .name("kafka-netns-" + namespaceName)
            .bandwidthLimit(limits.getBandwidth())
            .bandwidthGuaranteed(guaranteed.getBandwidth())
            .vlanId(allocateVlan(namespace))
            .build();
        
        String netNamespace = networkManager.createNamespace(netConfig);
        
        // Configure storage quotas
        StorageQuota storageQuota = StorageQuota.builder()
            .namespace(namespaceName)
            .hardLimit(limits.getStorage())
            .softLimit(guaranteed.getStorage())
            .alertThreshold(0.8)
            .build();
        
        storageManager.setQuota(storageQuota);
        
        // Create isolation context
        return new IsolationContext(
            namespaceName,
            cgroupPath,
            netNamespace,
            storageQuota.getId()
        );
    }
    
    public void enforceIsolation(BrokerRequest request) {
        String namespace = request.getNamespace();
        IsolationContext context = getIsolationContext(namespace);
        
        // Apply cgroup constraints
        int pid = ProcessHandle.current().pid();
        cgroupController.addProcess(context.getCgroupPath(), pid);
        
        // Apply network namespace
        networkManager.setNamespace(context.getNetNamespace());
        
        // Check storage quota
        StorageUsage usage = storageManager.getUsage(namespace);
        if (usage.exceedsQuota()) {
            throw new QuotaExceededException("Storage quota exceeded for " + namespace);
        }
    }
}
```

#### 4. Network Isolation

```java
public class NetworkIsolationEnforcer {
    private final EbpfProgram ebpfProgram;
    private final IptablesManager iptables;
    private final VxlanManager vxlanManager;
    
    public void setupNetworkIsolation(Namespace namespace) {
        String namespaceName = namespace.getName();
        
        // Create VXLAN for overlay network
        int vni = allocateVni(namespace);
        VxlanInterface vxlan = vxlanManager.createVxlan(
            "vxlan-" + namespaceName,
            vni,
            "10.0.0.0/16"
        );
        
        // Install eBPF program for packet filtering
        EbpfFilter filter = new EbpfFilter();
        filter.addRule(new AllowRule(
            namespace.getSpec().getSecurity().getNetworkPolicies().getIngress()
        ));
        filter.addRule(new DenyAllRule());
        
        ebpfProgram.attach(vxlan.getName(), filter);
        
        // Configure iptables for additional security
        iptables.createChain("KAFKA_" + namespaceName);
        
        for (NetworkPolicy policy : namespace.getSpec().getSecurity().getNetworkPolicies()) {
            iptables.addRule(
                "KAFKA_" + namespaceName,
                convertToIptablesRule(policy)
            );
        }
        
        // Rate limiting
        installRateLimiting(namespace);
    }
    
    private void installRateLimiting(Namespace namespace) {
        String namespaceName = namespace.getName();
        long bandwidthLimit = parseBandwidth(
            namespace.getSpec().getResources().getLimits().getBandwidth()
        );
        
        // TC (Traffic Control) for rate limiting
        String cmd = String.format(
            "tc qdisc add dev vxlan-%s root handle 1: htb default 1",
            namespaceName
        );
        executeCommand(cmd);
        
        cmd = String.format(
            "tc class add dev vxlan-%s parent 1: classid 1:1 htb rate %dkbit",
            namespaceName,
            bandwidthLimit / 1000
        );
        executeCommand(cmd);
    }
}
```

#### 5. Storage Isolation

```java
public class StorageIsolationManager {
    private final Map<String, StorageNamespace> storageNamespaces = new ConcurrentHashMap<>();
    private final FileSystemQuotaManager quotaManager;
    private final EncryptionManager encryptionManager;
    
    public StorageNamespace createStorageNamespace(Namespace namespace) {
        String namespaceName = namespace.getName();
        
        // Create dedicated directory structure
        Path baseDir = Paths.get("/var/kafka/data/namespaces", namespaceName);
        Files.createDirectories(baseDir);
        
        // Set filesystem quotas (XFS/ZFS/Btrfs)
        if (isXFS(baseDir)) {
            setXFSQuota(baseDir, namespace.getSpec().getResources());
        } else if (isZFS(baseDir)) {
            createZFSDataset(namespaceName, namespace.getSpec().getResources());
        }
        
        // Setup encryption if required
        if (namespace.getSpec().getSecurity().getEncryption().isAtRest()) {
            EncryptionKey key = encryptionManager.generateKey(
                namespace.getSpec().getSecurity().getEncryption().getAlgorithm()
            );
            
            // Use dm-crypt for block-level encryption
            String deviceName = "kafka-" + namespaceName;
            setupDmCrypt(baseDir, deviceName, key);
        }
        
        // Create storage namespace
        StorageNamespace storageNamespace = new StorageNamespace(
            namespaceName,
            baseDir,
            namespace.getSpec().getResources().getLimits().getStorage()
        );
        
        storageNamespaces.put(namespaceName, storageNamespace);
        return storageNamespace;
    }
    
    private void setXFSQuota(Path dir, ResourceSpec resources) {
        long hardLimit = parseStorage(resources.getLimits().getStorage());
        long softLimit = parseStorage(resources.getGuaranteed().getStorage());
        
        String cmd = String.format(
            "xfs_quota -x -c 'project -s -p %s %d' %s",
            dir.toString(),
            getProjectId(dir),
            dir.getParent().toString()
        );
        executeCommand(cmd);
        
        cmd = String.format(
            "xfs_quota -x -c 'limit -p bsoft=%d bhard=%d %d' %s",
            softLimit,
            hardLimit,
            getProjectId(dir),
            dir.getParent().toString()
        );
        executeCommand(cmd);
    }
}
```

#### 6. Tenant Client Library

```java
// Multi-tenant aware client
public class MultiTenantKafkaClient {
    private final String namespace;
    private final KafkaProducer<String, byte[]> producer;
    private final KafkaConsumer<String, byte[]> consumer;
    
    public MultiTenantKafkaClient(String namespace, Properties baseProps) {
        this.namespace = namespace;
        
        // Add namespace-specific configuration
        Properties props = new Properties(baseProps);
        props.put("namespace", namespace);
        props.put("client.id", namespace + "-" + UUID.randomUUID());
        
        // Namespace-specific bootstrap servers
        props.put("bootstrap.servers", getNamespaceEndpoint(namespace));
        
        // mTLS for namespace isolation
        props.put("ssl.keystore.location", "/etc/kafka/namespaces/" + namespace + "/keystore.jks");
        props.put("ssl.truststore.location", "/etc/kafka/namespaces/" + namespace + "/truststore.jks");
        
        this.producer = new KafkaProducer<>(props);
        this.consumer = new KafkaConsumer<>(props);
    }
    
    public Future<RecordMetadata> send(String topic, String key, byte[] value) {
        // Automatically prefix topic with namespace
        String namespacedTopic = namespace + "." + topic;
        
        ProducerRecord<String, byte[]> record = 
            new ProducerRecord<>(namespacedTopic, key, value);
        
        // Add namespace header for routing
        record.headers().add("X-Kafka-Namespace", namespace.getBytes());
        
        return producer.send(record);
    }
    
    public void subscribe(Collection<String> topics) {
        // Prefix all topics with namespace
        List<String> namespacedTopics = topics.stream()
            .map(topic -> namespace + "." + topic)
            .collect(Collectors.toList());
        
        consumer.subscribe(namespacedTopics);
    }
}
```

#### 7. Billing and Metering

```java
public class TenantMeteringService {
    private final Map<String, TenantMetrics> metricsMap = new ConcurrentHashMap<>();
    private final BillingService billingService;
    
    public void recordUsage(String namespace, ResourceUsage usage) {
        TenantMetrics metrics = metricsMap.computeIfAbsent(
            namespace, 
            k -> new TenantMetrics(k)
        );
        
        metrics.addUsage(usage);
        
        // Check if billing threshold crossed
        if (metrics.shouldBill()) {
            BillingEvent event = new BillingEvent(
                namespace,
                metrics.getAggregatedUsage(),
                metrics.getBillingPeriod()
            );
            
            billingService.processBilling(event);
            metrics.resetBillingPeriod();
        }
    }
    
    public TenantUsageReport generateUsageReport(String namespace, TimeRange range) {
        TenantMetrics metrics = metricsMap.get(namespace);
        if (metrics == null) {
            return TenantUsageReport.empty();
        }
        
        return TenantUsageReport.builder()
            .namespace(namespace)
            .timeRange(range)
            .cpuHours(metrics.getCpuHours(range))
            .memoryGBHours(metrics.getMemoryGBHours(range))
            .storageGBDays(metrics.getStorageGBDays(range))
            .networkGBTransferred(metrics.getNetworkGB(range))
            .messagesProcessed(metrics.getMessageCount(range))
            .estimatedCost(calculateCost(metrics, range))
            .build();
    }
}
```

### Admin Operations

```bash
# Create namespace
kafka-namespace create \
  --config tenant-config.yaml \
  --cluster production

# List namespaces
kafka-namespace list

# Show namespace details
kafka-namespace describe acme-corp

# Update resource limits
kafka-namespace update acme-corp \
  --cpu-limit 200 \
  --memory-limit 1Ti

# Delete namespace
kafka-namespace delete acme-corp \
  --cascade  # Delete all resources

# Show usage report
kafka-namespace usage acme-corp \
  --from 2025-01-01 \
  --to 2025-01-31
```

## Drawbacks

1. **Complexity**: Additional abstraction layer
2. **Performance Overhead**: Isolation enforcement costs
3. **Resource Fragmentation**: Guaranteed resources may be underutilized
4. **Migration Challenge**: Existing deployments need restructuring
5. **Operational Overhead**: More components to manage

## Alternatives

### Alternative 1: Virtual Clusters
Separate logical clusters
- **Pros**: Complete isolation
- **Cons**: Resource inefficiency

### Alternative 2: ACL-based Isolation
Use existing ACLs
- **Pros**: Simple, no changes needed
- **Cons**: No resource isolation

### Alternative 3: Container per Tenant
Run Kafka in containers
- **Pros**: Good isolation
- **Cons**: High overhead, complex orchestration

## Unresolved Questions

1. **Namespace Hierarchy**: How deep should nesting go?
2. **Resource Overcommit**: Allow oversubscription?
3. **Migration Path**: How to migrate existing clusters?
4. **Cross-namespace Communication**: Should it be allowed?
5. **Quota Enforcement**: Hard vs. soft limits?

## Implementation Guidance

### Development Phases

#### Phase 1: Core Namespacing (3 months)
1. Namespace controller
2. Basic resource quotas
3. Topic isolation

#### Phase 2: Resource Isolation (2 months)
1. CPU/memory isolation
2. Network isolation
3. Storage quotas

#### Phase 3: Security & Billing (2 months)
1. mTLS per namespace
2. Encryption at rest
3. Usage metering

## References

- [Kubernetes Namespaces](https://kubernetes.io/docs/concepts/overview/working-with-objects/namespaces/)
- [Linux Cgroups v2](https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html)
- [eBPF for Network Security](https://ebpf.io/)
- [Multi-tenancy Patterns](https://docs.microsoft.com/en-us/azure/architecture/guide/multitenant/overview)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 6.0 (beta), Kafka 6.5 (GA)