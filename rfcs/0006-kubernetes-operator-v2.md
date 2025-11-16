# RFC-0006: Kubernetes Native Operator v2

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Create an official Apache Kafka Operator for Kubernetes with declarative CRDs, auto-scaling, GitOps integration, and comprehensive lifecycle management. This reduces operational toil by 95%, enables one-command cluster deployment, and brings Kafka to cloud-native operational standards.

## Motivation

### Current Problems

- **Manual Operations**: Scaling, upgrades, and configuration require manual intervention
- **Complex Deployments**: StatefulSets require deep Kubernetes knowledge
- **No Auto-scaling**: Manual capacity planning and scaling
- **Limited Integration**: Poor GitOps and cloud-native tooling support
- **Fragmented Solutions**: Multiple community operators with different approaches

### Expected Benefits

1. **Simplified Operations**: Declarative configuration
2. **Auto-scaling**: Based on lag, throughput, CPU/memory
3. **Self-Healing**: Automatic recovery from failures
4. **GitOps Ready**: Declarative, version-controlled infrastructure
5. **Reduced Toil**: 95% reduction in operational tasks

## Detailed Design

### Custom Resource Definitions (CRDs)

```yaml
# KafkaCluster CRD
apiVersion: kafka.apache.org/v1
kind: KafkaCluster
metadata:
  name: production-cluster
  namespace: kafka
spec:
  version: "6.0.0"
  
  # Broker configuration
  brokers:
    replicas: 3
    resources:
      requests:
        cpu: "4"
        memory: "16Gi"
      limits:
        cpu: "8"
        memory: "32Gi"
    storage:
      type: disaggregated  # or traditional
      class: fast-ssd
      size: 100Gi  # cache size for disaggregated
      remote:
        type: s3
        bucket: kafka-data-prod
        region: us-east-1
    config:
      auto.create.topics.enable: false
      compression.type: zstd
      min.insync.replicas: 2
  
  # Auto-scaling configuration
  autoScaling:
    enabled: true
    minReplicas: 3
    maxReplicas: 50
    metrics:
      - type: consumerLag
        threshold: 10000
      - type: throughput
        targetMBps: 100
      - type: cpu
        targetPercentage: 70
    behavior:
      scaleUp:
        stabilizationWindowSeconds: 60
        policies:
        - type: Percent
          value: 100  # double capacity
          periodSeconds: 300
      scaleDown:
        stabilizationWindowSeconds: 300
        policies:
        - type: Pods
          value: 1
          periodSeconds: 60
  
  # Multi-tenancy
  tenants:
    - name: team-analytics
      namespaces: ["analytics-*"]
      quotas:
        topics: 100
        partitions: 1000
        throughputMBps: 50
        storageTB: 10
    - name: team-payments
      namespaces: ["payments-*"]
      quotas:
        topics: 50
        partitions: 500
        throughputMBps: 100
        storageTB: 5
  
  # Observability
  monitoring:
    openTelemetry:
      enabled: true
      endpoint: otel-collector.monitoring:4317
    metrics:
      enabled: true
      interval: 30s
  
  # Maintenance windows
  maintenance:
    windows:
      - day: Sunday
        startTime: "02:00"
        duration: 4h
    autoUpgrade:
      enabled: true
      channel: stable  # or fast, lts
```

```yaml
# KafkaTopic CRD
apiVersion: kafka.apache.org/v1
kind: KafkaTopic
metadata:
  name: user-events
  namespace: kafka
spec:
  cluster: production-cluster
  partitions: 12
  replicationFactor: 3
  config:
    retention.ms: 604800000  # 7 days
    compression.type: zstd
    segment.ms: 3600000  # 1 hour
  schema:
    format: avro
    compatibility: BACKWARD
    definition: |
      {
        "type": "record",
        "name": "UserEvent",
        "fields": [
          {"name": "userId", "type": "string"},
          {"name": "eventType", "type": "string"},
          {"name": "timestamp", "type": "long"}
        ]
      }
```

### Operator Architecture

```go
// Main controller
package controllers

import (
    "context"
    kafkav1 "github.com/apache/kafka-operator/api/v1"
    "sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type KafkaClusterReconciler struct {
    client.Client
    Scheme *runtime.Scheme
    Recorder record.EventRecorder
}

func (r *KafkaClusterReconciler) Reconcile(
    ctx context.Context, 
    req reconcile.Request,
) (reconcile.Result, error) {
    
    // Fetch the KafkaCluster instance
    cluster := &kafkav1.KafkaCluster{}
    err := r.Get(ctx, req.NamespacedName, cluster)
    if err != nil {
        return reconcile.Result{}, client.IgnoreNotFound(err)
    }
    
    // State machine for cluster lifecycle
    switch cluster.Status.Phase {
    case "":
        return r.handleCreation(ctx, cluster)
    case kafkav1.ClusterPending:
        return r.handlePending(ctx, cluster)
    case kafkav1.ClusterRunning:
        return r.handleRunning(ctx, cluster)
    case kafkav1.ClusterScaling:
        return r.handleScaling(ctx, cluster)
    case kafkav1.ClusterUpgrading:
        return r.handleUpgrading(ctx, cluster)
    default:
        return reconcile.Result{}, fmt.Errorf("unknown phase: %s", cluster.Status.Phase)
    }
}

func (r *KafkaClusterReconciler) handleRunning(
    ctx context.Context,
    cluster *kafkav1.KafkaCluster,
) (reconcile.Result, error) {
    
    // Check if scaling needed
    if shouldScale := r.evaluateAutoScaling(ctx, cluster); shouldScale {
        return r.triggerScaling(ctx, cluster)
    }
    
    // Check if upgrade available
    if shouldUpgrade := r.checkUpgrade(cluster); shouldUpgrade {
        return r.triggerUpgrade(ctx, cluster)
    }
    
    // Health checks
    if err := r.performHealthChecks(ctx, cluster); err != nil {
        return r.handleUnhealthy(ctx, cluster, err)
    }
    
    // Update metrics
    r.updateMetrics(cluster)
    
    // Requeue after interval
    return reconcile.Result{RequeueAfter: 30 * time.Second}, nil
}
```

### Auto-scaling Implementation

```go
type AutoScaler struct {
    metricsClient metrics.Interface
    kafkaClient   kafka.Client
}

func (a *AutoScaler) evaluateScaling(
    cluster *kafkav1.KafkaCluster,
) (int32, error) {
    
    currentReplicas := cluster.Status.Replicas
    desiredReplicas := currentReplicas
    
    for _, metric := range cluster.Spec.AutoScaling.Metrics {
        switch metric.Type {
        case "consumerLag":
            lag := a.getMaxConsumerLag(cluster)
            if lag > metric.Threshold {
                // Scale up based on lag
                desiredReplicas = a.calculateScaleUpTarget(
                    currentReplicas,
                    lag,
                    metric.Threshold,
                )
            }
            
        case "throughput":
            mbps := a.getCurrentThroughput(cluster)
            targetPerBroker := metric.TargetMBps
            needed := int32(math.Ceil(mbps / targetPerBroker))
            if needed > currentReplicas {
                desiredReplicas = needed
            }
            
        case "cpu":
            avgCPU := a.getAverageCPU(cluster)
            if avgCPU > metric.TargetPercentage {
                // Scale up
                scaleFactor := avgCPU / metric.TargetPercentage
                desiredReplicas = int32(float64(currentReplicas) * scaleFactor)
            } else if avgCPU < metric.TargetPercentage * 0.5 {
                // Scale down if under 50% of target
                desiredReplicas = currentReplicas - 1
            }
        }
    }
    
    // Apply min/max constraints
    desiredReplicas = max(
        cluster.Spec.AutoScaling.MinReplicas,
        min(desiredReplicas, cluster.Spec.AutoScaling.MaxReplicas),
    )
    
    return desiredReplicas, nil
}
```

### Progressive Rollout

```go
func (r *KafkaClusterReconciler) performRollingUpgrade(
    ctx context.Context,
    cluster *kafkav1.KafkaCluster,
) error {
    
    // Get all broker pods
    pods := &corev1.PodList{}
    err := r.List(ctx, pods, client.MatchingLabels{
        "app": "kafka",
        "cluster": cluster.Name,
    })
    
    // Determine upgrade strategy
    strategy := cluster.Spec.UpgradeStrategy
    maxUnavailable := strategy.MaxUnavailable
    
    // Rolling upgrade with partition reassignment
    for _, pod := range pods.Items {
        // Check if pod needs upgrade
        if pod.Labels["version"] == cluster.Spec.Version {
            continue
        }
        
        // Reassign leadership from this broker
        if err := r.reassignLeadership(pod.Name); err != nil {
            return err
        }
        
        // Wait for reassignment to complete
        if err := r.waitForReassignment(); err != nil {
            return err
        }
        
        // Delete pod for upgrade
        if err := r.Delete(ctx, &pod); err != nil {
            return err
        }
        
        // Wait for new pod to be ready
        if err := r.waitForPodReady(ctx, pod.Name); err != nil {
            return err
        }
        
        // Verify broker joined cluster
        if err := r.verifyBrokerHealth(pod.Name); err != nil {
            return err
        }
    }
    
    return nil
}
```

### GitOps Integration

```yaml
# Flux GitOps example
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - kafka-cluster.yaml
  - kafka-topics/
  
patchesStrategicMerge:
  - |-
    apiVersion: kafka.apache.org/v1
    kind: KafkaCluster
    metadata:
      name: production-cluster
    spec:
      brokers:
        replicas: 5  # Scale up for Black Friday
```

## Drawbacks

1. **Complexity**: Operator adds another layer of complexity
2. **Lock-in**: Specific to Kubernetes deployments
3. **Learning Curve**: Teams need to understand CRDs
4. **Debugging**: Additional abstraction layer
5. **Version Compatibility**: Must maintain compatibility matrix

## Alternatives

### Alternative 1: Strimzi Enhancement
Contribute to existing Strimzi operator
- **Pros**: Mature project, community
- **Cons**: Not official Apache Kafka

### Alternative 2: Helm Charts Only
Pure Helm-based deployment
- **Pros**: Simple, familiar
- **Cons**: No automation, no CRDs

### Alternative 3: Terraform Modules
Infrastructure as code approach
- **Pros**: Cloud-agnostic
- **Cons**: Not Kubernetes-native

## Unresolved Questions

1. **Multi-cluster Management**: How to manage multiple clusters?
2. **Backup/Restore**: Automated backup strategies?
3. **Cross-namespace**: Support for cross-namespace access?
4. **RBAC**: Fine-grained permissions model?
5. **Cost Attribution**: How to track costs per tenant?
6. **Disaster Recovery**: Automated DR scenarios?

## Implementation Guidance

### Development Phases

#### Phase 1: Core Operator (2 months)
1. Basic CRDs (KafkaCluster, KafkaTopic)
2. StatefulSet management
3. Basic lifecycle (create, delete, scale)
4. Health monitoring

#### Phase 2: Advanced Features (2 months)
1. Auto-scaling implementation
2. Rolling upgrades
3. Multi-tenancy support
4. Backup/restore

#### Phase 3: Production Features (2 months)
1. GitOps integration
2. Advanced monitoring
3. Cost management
4. Disaster recovery

## References

- [Operator SDK](https://sdk.operatorframework.io/)
- [Strimzi](https://strimzi.io/)
- [Kubernetes Controllers](https://kubernetes.io/docs/concepts/architecture/controller/)
- [Custom Resources](https://kubernetes.io/docs/concepts/extend-kubernetes/api-extension/custom-resources/)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 5.0 (beta), Kafka 5.5 (GA)