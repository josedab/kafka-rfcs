# Apache Kafka Kubernetes Operator v2

Official Apache Kafka Operator for Kubernetes with declarative CRDs, auto-scaling, GitOps integration, and comprehensive lifecycle management.

> **Implementation of RFC-0006**: This operator implements the vision outlined in [RFC-0006: Kubernetes Native Operator v2](../rfcs/0006-kubernetes-operator-v2.md)

## Features

- **Declarative Configuration**: Define Kafka clusters using Kubernetes Custom Resources
- **Auto-scaling**: Automatic scaling based on consumer lag, throughput, CPU, and memory metrics
- **Self-Healing**: Automatic recovery from failures and pod replacements
- **Rolling Upgrades**: Zero-downtime upgrades with automatic partition reassignment
- **Multi-Tenancy**: Built-in support for tenant isolation and quotas
- **GitOps Ready**: Fully declarative, version-controlled infrastructure
- **Observability**: Native OpenTelemetry and metrics integration
- **Disaggregated Storage**: Support for S3, GCS, and Azure Blob Storage

## Quick Start

### Prerequisites

- Kubernetes cluster 1.24+
- kubectl configured to access your cluster
- Cluster admin permissions

### Installation

1. **Install CRDs**:
```bash
kubectl apply -f config/crd/
```

2. **Create namespace**:
```bash
kubectl create namespace kafka-operator-system
```

3. **Deploy operator**:
```bash
kubectl apply -f config/rbac/
kubectl apply -f config/manager/
```

4. **Verify installation**:
```bash
kubectl get pods -n kafka-operator-system
```

### Deploy a Kafka Cluster

Create a namespace for your Kafka cluster:
```bash
kubectl create namespace kafka
```

Deploy a simple Kafka cluster:
```yaml
apiVersion: kafka.apache.org/v1
kind: KafkaCluster
metadata:
  name: my-cluster
  namespace: kafka
spec:
  version: "3.6.0"
  brokers:
    replicas: 3
    resources:
      requests:
        cpu: "2"
        memory: "8Gi"
      limits:
        cpu: "4"
        memory: "16Gi"
    storage:
      type: traditional
      class: standard
      size: 100Gi
```

Apply the configuration:
```bash
kubectl apply -f my-cluster.yaml
```

Check cluster status:
```bash
kubectl get kafkacluster -n kafka
kubectl describe kafkacluster my-cluster -n kafka
```

### Create a Topic

```yaml
apiVersion: kafka.apache.org/v1
kind: KafkaTopic
metadata:
  name: my-topic
  namespace: kafka
spec:
  cluster: my-cluster
  partitions: 12
  replicationFactor: 3
  config:
    retention.ms: "604800000"  # 7 days
    compression.type: "zstd"
```

Apply the topic:
```bash
kubectl apply -f my-topic.yaml
```

## Advanced Features

### Auto-scaling

Enable auto-scaling based on multiple metrics:

```yaml
spec:
  autoScaling:
    enabled: true
    minReplicas: 3
    maxReplicas: 20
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
          value: 100  # Double capacity
          periodSeconds: 300
      scaleDown:
        stabilizationWindowSeconds: 300
        policies:
        - type: Pods
          value: 1  # Remove 1 pod at a time
          periodSeconds: 60
```

### Disaggregated Storage

Configure disaggregated storage with S3:

```yaml
spec:
  brokers:
    storage:
      type: disaggregated
      class: fast-ssd
      size: 100Gi  # Cache size
      remote:
        type: s3
        bucket: my-kafka-data
        region: us-east-1
```

### Multi-Tenancy

Define tenant quotas and isolation:

```yaml
spec:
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
```

### Automatic Upgrades

Configure maintenance windows and automatic upgrades:

```yaml
spec:
  maintenance:
    windows:
      - day: Sunday
        startTime: "02:00"
        duration: 4h
    autoUpgrade:
      enabled: true
      channel: stable  # or fast, lts
```

### Schema Management

Define schemas with topic creation:

```yaml
spec:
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

## GitOps Integration

The operator is designed to work seamlessly with GitOps tools like Flux and ArgoCD:

### Flux Example

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - kafka-cluster.yaml
  - topics/

patchesStrategicMerge:
  - |-
    apiVersion: kafka.apache.org/v1
    kind: KafkaCluster
    metadata:
      name: production-cluster
    spec:
      brokers:
        replicas: 5  # Scale for Black Friday
```

### ArgoCD Example

```yaml
apiVersion: argoproj.io/v1alpha1
kind: Application
metadata:
  name: kafka-cluster
spec:
  project: default
  source:
    repoURL: https://github.com/your-org/kafka-config
    targetRevision: main
    path: clusters/production
  destination:
    server: https://kubernetes.default.svc
    namespace: kafka
  syncPolicy:
    automated:
      prune: true
      selfHeal: true
```

## Monitoring and Observability

### OpenTelemetry Integration

```yaml
spec:
  monitoring:
    openTelemetry:
      enabled: true
      endpoint: otel-collector.monitoring:4317
    metrics:
      enabled: true
      interval: 30s
```

### Prometheus Metrics

The operator exposes metrics on `:8080/metrics`:

- `kafka_cluster_status` - Cluster phase and status
- `kafka_cluster_replicas` - Number of broker replicas
- `kafka_cluster_ready_replicas` - Number of ready replicas
- `kafka_topic_partitions` - Number of partitions per topic
- `kafka_autoscaling_desired_replicas` - Auto-scaling desired replicas

## Architecture

### Components

- **KafkaCluster Controller**: Manages Kafka cluster lifecycle
- **KafkaTopic Controller**: Manages topic creation and configuration
- **Auto-scaler**: Evaluates metrics and triggers scaling operations
- **Health Checker**: Performs comprehensive health checks
- **Upgrade Manager**: Handles rolling upgrades with zero downtime

### State Machine

KafkaCluster phases:
- `Pending`: Initial creation, resources being provisioned
- `Running`: Cluster is healthy and operational
- `Scaling`: Scaling operation in progress
- `Upgrading`: Upgrade operation in progress
- `Failed`: Cluster is in a failed state

## Development

### Prerequisites

- Go 1.21+
- Docker
- kubectl
- Kind or Minikube for local testing

### Building

```bash
# Build the operator binary
make build

# Build Docker image
make docker-build IMG=myregistry/kafka-operator:dev

# Push Docker image
make docker-push IMG=myregistry/kafka-operator:dev
```

### Running Locally

```bash
# Install CRDs
make install

# Run operator locally
make run
```

### Testing

```bash
# Run tests
make test

# Run with coverage
go test ./... -coverprofile=coverage.out
go tool cover -html=coverage.out
```

## Configuration Reference

See the [Configuration Reference](docs/configuration.md) for detailed documentation of all available options.

## Troubleshooting

### Cluster Not Starting

Check the operator logs:
```bash
kubectl logs -n kafka-operator-system deployment/kafka-operator-controller-manager
```

Check cluster events:
```bash
kubectl describe kafkacluster <name> -n <namespace>
```

### Auto-scaling Not Working

Verify metrics are being collected:
```bash
kubectl logs -n kafka-operator-system deployment/kafka-operator-controller-manager | grep autoscaling
```

Check auto-scaling configuration:
```bash
kubectl get kafkacluster <name> -n <namespace> -o yaml
```

### Topic Creation Failed

Check topic status:
```bash
kubectl describe kafkatopic <name> -n <namespace>
```

Verify cluster is running:
```bash
kubectl get kafkacluster -n <namespace>
```

## Contributing

We welcome contributions! Please see [CONTRIBUTING.md](CONTRIBUTING.md) for details.

## License

Apache License 2.0 - see [LICENSE](../LICENSE) for details.

## References

- [RFC-0006: Kubernetes Native Operator v2](../rfcs/0006-kubernetes-operator-v2.md)
- [Operator SDK Documentation](https://sdk.operatorframework.io/)
- [Kubernetes Operators](https://kubernetes.io/docs/concepts/extend-kubernetes/operator/)
- [Controller Runtime](https://github.com/kubernetes-sigs/controller-runtime)

## Support

- GitHub Issues: https://github.com/apache/kafka/issues
- Mailing List: dev@kafka.apache.org
- Slack: #kafka-operator on ASF Slack

## Roadmap

See [RFC-0006](../rfcs/0006-kubernetes-operator-v2.md) for the complete roadmap and implementation phases:

- **Phase 1**: Core operator (CRDs, lifecycle management) - Q1 2025
- **Phase 2**: Advanced features (auto-scaling, upgrades) - Q2 2025
- **Phase 3**: Production features (GitOps, DR) - Q3 2025
