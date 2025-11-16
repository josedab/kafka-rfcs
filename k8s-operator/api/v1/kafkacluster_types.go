// Copyright 2025 The Apache Software Foundation
// Licensed under the Apache License, Version 2.0

package v1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ClusterPhase represents the current state of the cluster
type ClusterPhase string

const (
	ClusterPending   ClusterPhase = "Pending"
	ClusterRunning   ClusterPhase = "Running"
	ClusterScaling   ClusterPhase = "Scaling"
	ClusterUpgrading ClusterPhase = "Upgrading"
	ClusterFailed    ClusterPhase = "Failed"
)

// StorageType defines the type of storage for Kafka
type StorageType string

const (
	StorageTypeDisaggregated StorageType = "disaggregated"
	StorageTypeTraditional   StorageType = "traditional"
)

// RemoteStorageType defines the remote storage backend
type RemoteStorageType string

const (
	RemoteStorageS3    RemoteStorageType = "s3"
	RemoteStorageGCS   RemoteStorageType = "gcs"
	RemoteStorageAzure RemoteStorageType = "azure"
)

// MetricType defines the type of metric for auto-scaling
type MetricType string

const (
	MetricTypeConsumerLag MetricType = "consumerLag"
	MetricTypeThroughput  MetricType = "throughput"
	MetricTypeCPU         MetricType = "cpu"
	MetricTypeMemory      MetricType = "memory"
)

// ScalingPolicyType defines the type of scaling policy
type ScalingPolicyType string

const (
	ScalingPolicyPercent ScalingPolicyType = "Percent"
	ScalingPolicyPods    ScalingPolicyType = "Pods"
)

// UpgradeChannel defines the upgrade channel
type UpgradeChannel string

const (
	UpgradeChannelStable UpgradeChannel = "stable"
	UpgradeChannelFast   UpgradeChannel = "fast"
	UpgradeChannelLTS    UpgradeChannel = "lts"
)

// KafkaClusterSpec defines the desired state of KafkaCluster
type KafkaClusterSpec struct {
	// Version is the Kafka version to deploy
	// +kubebuilder:validation:Required
	Version string `json:"version"`

	// Brokers configuration
	// +kubebuilder:validation:Required
	Brokers BrokerConfig `json:"brokers"`

	// AutoScaling configuration
	// +optional
	AutoScaling *AutoScalingConfig `json:"autoScaling,omitempty"`

	// Tenants configuration for multi-tenancy
	// +optional
	Tenants []TenantConfig `json:"tenants,omitempty"`

	// Monitoring configuration
	// +optional
	Monitoring *MonitoringConfig `json:"monitoring,omitempty"`

	// Maintenance windows and upgrade policy
	// +optional
	Maintenance *MaintenanceConfig `json:"maintenance,omitempty"`
}

// BrokerConfig defines the broker configuration
type BrokerConfig struct {
	// Replicas is the number of broker replicas
	// +kubebuilder:validation:Minimum=1
	Replicas int32 `json:"replicas"`

	// Resources defines the resource requirements for brokers
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// Storage configuration
	// +optional
	Storage *StorageConfig `json:"storage,omitempty"`

	// Config is the broker-level Kafka configuration
	// +optional
	Config map[string]string `json:"config,omitempty"`
}

// StorageConfig defines storage configuration
type StorageConfig struct {
	// Type of storage (disaggregated or traditional)
	Type StorageType `json:"type"`

	// Class is the storage class name
	Class string `json:"class"`

	// Size is the storage size (cache size for disaggregated)
	Size string `json:"size"`

	// Remote storage configuration (for disaggregated storage)
	// +optional
	Remote *RemoteStorageConfig `json:"remote,omitempty"`
}

// RemoteStorageConfig defines remote storage backend
type RemoteStorageConfig struct {
	// Type of remote storage (s3, gcs, azure)
	Type RemoteStorageType `json:"type"`

	// Bucket name
	Bucket string `json:"bucket"`

	// Region for the storage backend
	// +optional
	Region string `json:"region,omitempty"`
}

// AutoScalingConfig defines auto-scaling configuration
type AutoScalingConfig struct {
	// Enabled indicates if auto-scaling is enabled
	Enabled bool `json:"enabled"`

	// MinReplicas is the minimum number of replicas
	// +kubebuilder:validation:Minimum=1
	MinReplicas int32 `json:"minReplicas"`

	// MaxReplicas is the maximum number of replicas
	MaxReplicas int32 `json:"maxReplicas"`

	// Metrics to use for auto-scaling
	Metrics []AutoScalingMetric `json:"metrics"`

	// Behavior defines scaling behavior policies
	// +optional
	Behavior *ScalingBehavior `json:"behavior,omitempty"`
}

// AutoScalingMetric defines a metric for auto-scaling
type AutoScalingMetric struct {
	// Type of metric
	Type MetricType `json:"type"`

	// Threshold for the metric (used for consumerLag)
	// +optional
	Threshold *float64 `json:"threshold,omitempty"`

	// TargetMBps for throughput-based scaling
	// +optional
	TargetMBps *float64 `json:"targetMBps,omitempty"`

	// TargetPercentage for CPU/memory-based scaling
	// +optional
	TargetPercentage *float64 `json:"targetPercentage,omitempty"`
}

// ScalingBehavior defines scaling behavior
type ScalingBehavior struct {
	// ScaleUp defines scale-up behavior
	// +optional
	ScaleUp *ScalingRules `json:"scaleUp,omitempty"`

	// ScaleDown defines scale-down behavior
	// +optional
	ScaleDown *ScalingRules `json:"scaleDown,omitempty"`
}

// ScalingRules defines rules for scaling
type ScalingRules struct {
	// StabilizationWindowSeconds is the stabilization window
	StabilizationWindowSeconds int32 `json:"stabilizationWindowSeconds"`

	// Policies is a list of scaling policies
	Policies []ScalingPolicy `json:"policies"`
}

// ScalingPolicy defines a scaling policy
type ScalingPolicy struct {
	// Type of policy (Percent or Pods)
	Type ScalingPolicyType `json:"type"`

	// Value of the policy
	Value int32 `json:"value"`

	// PeriodSeconds is the time window for the policy
	PeriodSeconds int32 `json:"periodSeconds"`
}

// TenantConfig defines tenant configuration
type TenantConfig struct {
	// Name of the tenant
	Name string `json:"name"`

	// Namespaces assigned to this tenant
	Namespaces []string `json:"namespaces"`

	// Quotas for this tenant
	Quotas TenantQuotas `json:"quotas"`
}

// TenantQuotas defines quotas for a tenant
type TenantQuotas struct {
	// Topics is the maximum number of topics
	Topics int32 `json:"topics"`

	// Partitions is the maximum number of partitions
	Partitions int32 `json:"partitions"`

	// ThroughputMBps is the maximum throughput in MB/s
	ThroughputMBps float64 `json:"throughputMBps"`

	// StorageTB is the maximum storage in TB
	StorageTB float64 `json:"storageTB"`
}

// MonitoringConfig defines monitoring configuration
type MonitoringConfig struct {
	// OpenTelemetry configuration
	// +optional
	OpenTelemetry *OpenTelemetryConfig `json:"openTelemetry,omitempty"`

	// Metrics configuration
	// +optional
	Metrics *MetricsConfig `json:"metrics,omitempty"`
}

// OpenTelemetryConfig defines OpenTelemetry configuration
type OpenTelemetryConfig struct {
	// Enabled indicates if OpenTelemetry is enabled
	Enabled bool `json:"enabled"`

	// Endpoint is the OpenTelemetry collector endpoint
	Endpoint string `json:"endpoint"`
}

// MetricsConfig defines metrics configuration
type MetricsConfig struct {
	// Enabled indicates if metrics are enabled
	Enabled bool `json:"enabled"`

	// Interval for metrics collection
	Interval string `json:"interval"`
}

// MaintenanceConfig defines maintenance configuration
type MaintenanceConfig struct {
	// Windows defines maintenance windows
	// +optional
	Windows []MaintenanceWindow `json:"windows,omitempty"`

	// AutoUpgrade configuration
	// +optional
	AutoUpgrade *AutoUpgradeConfig `json:"autoUpgrade,omitempty"`
}

// MaintenanceWindow defines a maintenance window
type MaintenanceWindow struct {
	// Day of the week
	Day string `json:"day"`

	// StartTime in HH:MM format
	StartTime string `json:"startTime"`

	// Duration of the maintenance window
	Duration string `json:"duration"`
}

// AutoUpgradeConfig defines auto-upgrade configuration
type AutoUpgradeConfig struct {
	// Enabled indicates if auto-upgrade is enabled
	Enabled bool `json:"enabled"`

	// Channel for upgrades (stable, fast, lts)
	Channel UpgradeChannel `json:"channel"`
}

// KafkaClusterStatus defines the observed state of KafkaCluster
type KafkaClusterStatus struct {
	// Phase is the current phase of the cluster
	Phase ClusterPhase `json:"phase,omitempty"`

	// Replicas is the total number of broker replicas
	Replicas int32 `json:"replicas,omitempty"`

	// ReadyReplicas is the number of ready broker replicas
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// Conditions represent the latest available observations
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// ObservedGeneration is the most recent generation observed
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:subresource:scale:specpath=.spec.brokers.replicas,statuspath=.status.replicas
// +kubebuilder:printcolumn:name="Version",type=string,JSONPath=`.spec.version`
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=`.spec.brokers.replicas`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// KafkaCluster is the Schema for the kafkaclusters API
type KafkaCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KafkaClusterSpec   `json:"spec,omitempty"`
	Status KafkaClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// KafkaClusterList contains a list of KafkaCluster
type KafkaClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KafkaCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&KafkaCluster{}, &KafkaClusterList{})
}
