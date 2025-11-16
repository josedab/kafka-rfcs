// Copyright 2025 The Apache Software Foundation
// Licensed under the Apache License, Version 2.0

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TopicPhase represents the current state of the topic
type TopicPhase string

const (
	TopicPending TopicPhase = "Pending"
	TopicReady   TopicPhase = "Ready"
	TopicFailed  TopicPhase = "Failed"
)

// SchemaFormat defines the schema format
type SchemaFormat string

const (
	SchemaFormatAvro     SchemaFormat = "avro"
	SchemaFormatJSON     SchemaFormat = "json"
	SchemaFormatProtobuf SchemaFormat = "protobuf"
)

// CompatibilityMode defines schema compatibility mode
type CompatibilityMode string

const (
	CompatibilityBackward            CompatibilityMode = "BACKWARD"
	CompatibilityBackwardTransitive  CompatibilityMode = "BACKWARD_TRANSITIVE"
	CompatibilityForward             CompatibilityMode = "FORWARD"
	CompatibilityForwardTransitive   CompatibilityMode = "FORWARD_TRANSITIVE"
	CompatibilityFull                CompatibilityMode = "FULL"
	CompatibilityFullTransitive      CompatibilityMode = "FULL_TRANSITIVE"
	CompatibilityNone                CompatibilityMode = "NONE"
)

// KafkaTopicSpec defines the desired state of KafkaTopic
type KafkaTopicSpec struct {
	// Cluster is the reference to the KafkaCluster
	// +kubebuilder:validation:Required
	Cluster string `json:"cluster"`

	// Partitions is the number of partitions
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Required
	Partitions int32 `json:"partitions"`

	// ReplicationFactor is the replication factor
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Required
	ReplicationFactor int32 `json:"replicationFactor"`

	// Config is the topic-level configuration
	// +optional
	Config map[string]string `json:"config,omitempty"`

	// Schema configuration for the topic
	// +optional
	Schema *SchemaConfig `json:"schema,omitempty"`
}

// SchemaConfig defines schema configuration
type SchemaConfig struct {
	// Format of the schema (avro, json, protobuf)
	Format SchemaFormat `json:"format"`

	// Compatibility mode
	Compatibility CompatibilityMode `json:"compatibility"`

	// Definition is the schema definition
	Definition string `json:"definition"`
}

// KafkaTopicStatus defines the observed state of KafkaTopic
type KafkaTopicStatus struct {
	// Phase is the current phase of the topic
	Phase TopicPhase `json:"phase,omitempty"`

	// Partitions is the actual number of partitions
	Partitions int32 `json:"partitions,omitempty"`

	// ReplicationFactor is the actual replication factor
	ReplicationFactor int32 `json:"replicationFactor,omitempty"`

	// Conditions represent the latest available observations
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// ObservedGeneration is the most recent generation observed
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Cluster",type=string,JSONPath=`.spec.cluster`
// +kubebuilder:printcolumn:name="Partitions",type=integer,JSONPath=`.spec.partitions`
// +kubebuilder:printcolumn:name="Replication",type=integer,JSONPath=`.spec.replicationFactor`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// KafkaTopic is the Schema for the kafkatopics API
type KafkaTopic struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KafkaTopicSpec   `json:"spec,omitempty"`
	Status KafkaTopicStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// KafkaTopicList contains a list of KafkaTopic
type KafkaTopicList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KafkaTopic `json:"items"`
}

func init() {
	SchemeBuilder.Register(&KafkaTopic{}, &KafkaTopicList{})
}
