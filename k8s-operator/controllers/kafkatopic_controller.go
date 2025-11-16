// Copyright 2025 The Apache Software Foundation
// Licensed under the Apache License, Version 2.0

package controllers

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kafkav1 "github.com/apache/kafka-operator/api/v1"
)

const (
	// TopicFinalizerName is the finalizer name for KafkaTopic
	TopicFinalizerName = "kafka.apache.org/topic-finalizer"
)

// KafkaTopicReconciler reconciles a KafkaTopic object
type KafkaTopicReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
}

// +kubebuilder:rbac:groups=kafka.apache.org,resources=kafkatopics,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kafka.apache.org,resources=kafkatopics/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kafka.apache.org,resources=kafkatopics/finalizers,verbs=update
// +kubebuilder:rbac:groups=kafka.apache.org,resources=kafkaclusters,verbs=get;list;watch

// Reconcile is part of the main kubernetes reconciliation loop
func (r *KafkaTopicReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Fetch the KafkaTopic instance
	topic := &kafkav1.KafkaTopic{}
	err := r.Get(ctx, req.NamespacedName, topic)
	if err != nil {
		if errors.IsNotFound(err) {
			logger.Info("KafkaTopic resource not found. Ignoring since object must be deleted")
			return ctrl.Result{}, nil
		}
		logger.Error(err, "Failed to get KafkaTopic")
		return ctrl.Result{}, err
	}

	// Handle deletion
	if !topic.ObjectMeta.DeletionTimestamp.IsZero() {
		return r.handleDeletion(ctx, topic)
	}

	// Add finalizer if not present
	if !controllerutil.ContainsFinalizer(topic, TopicFinalizerName) {
		controllerutil.AddFinalizer(topic, TopicFinalizerName)
		if err := r.Update(ctx, topic); err != nil {
			return ctrl.Result{}, err
		}
	}

	// Get the referenced KafkaCluster
	cluster := &kafkav1.KafkaCluster{}
	err = r.Get(ctx, types.NamespacedName{
		Name:      topic.Spec.Cluster,
		Namespace: topic.Namespace,
	}, cluster)
	if err != nil {
		if errors.IsNotFound(err) {
			logger.Error(err, "Referenced KafkaCluster not found", "cluster", topic.Spec.Cluster)
			topic.Status.Phase = kafkav1.TopicFailed
			r.Status().Update(ctx, topic)
			r.Recorder.Event(topic, corev1.EventTypeWarning, "ClusterNotFound", fmt.Sprintf("Cluster %s not found", topic.Spec.Cluster))
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Ensure cluster is running
	if cluster.Status.Phase != kafkav1.ClusterRunning {
		logger.Info("Cluster is not running yet", "cluster", cluster.Name, "phase", cluster.Status.Phase)
		topic.Status.Phase = kafkav1.TopicPending
		r.Status().Update(ctx, topic)
		return ctrl.Result{RequeueAfter: RequeueInterval}, nil
	}

	// Process topic based on its current phase
	switch topic.Status.Phase {
	case "":
		return r.handleTopicCreation(ctx, topic, cluster)
	case kafkav1.TopicPending:
		return r.handleTopicPending(ctx, topic, cluster)
	case kafkav1.TopicReady:
		return r.handleTopicReady(ctx, topic, cluster)
	case kafkav1.TopicFailed:
		return r.handleTopicFailed(ctx, topic, cluster)
	default:
		logger.Error(fmt.Errorf("unknown phase: %s", topic.Status.Phase), "Unknown topic phase")
		return ctrl.Result{}, nil
	}
}

// handleTopicCreation handles initial topic creation
func (r *KafkaTopicReconciler) handleTopicCreation(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Creating new KafkaTopic", "topic", topic.Name)

	// Set initial status
	topic.Status.Phase = kafkav1.TopicPending
	topic.Status.Partitions = 0
	topic.Status.ReplicationFactor = 0

	if err := r.Status().Update(ctx, topic); err != nil {
		logger.Error(err, "Failed to update KafkaTopic status")
		return ctrl.Result{}, err
	}

	r.Recorder.Event(topic, corev1.EventTypeNormal, "Creating", "Starting topic creation")

	return ctrl.Result{Requeue: true}, nil
}

// handleTopicPending handles topic in pending state
func (r *KafkaTopicReconciler) handleTopicPending(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Creating topic in Kafka cluster", "topic", topic.Name, "cluster", cluster.Name)

	// Create the topic in the Kafka cluster
	// In a real implementation, this would use the Kafka Admin API
	if err := r.createTopicInKafka(ctx, topic, cluster); err != nil {
		logger.Error(err, "Failed to create topic in Kafka")
		topic.Status.Phase = kafkav1.TopicFailed
		r.Status().Update(ctx, topic)
		r.Recorder.Event(topic, corev1.EventTypeWarning, "CreationFailed", err.Error())
		return ctrl.Result{}, err
	}

	// Update status
	topic.Status.Phase = kafkav1.TopicReady
	topic.Status.Partitions = topic.Spec.Partitions
	topic.Status.ReplicationFactor = topic.Spec.ReplicationFactor

	if err := r.Status().Update(ctx, topic); err != nil {
		logger.Error(err, "Failed to update status")
		return ctrl.Result{}, err
	}

	r.Recorder.Event(topic, corev1.EventTypeNormal, "Created", "Topic created successfully in Kafka cluster")

	return ctrl.Result{}, nil
}

// handleTopicReady handles topic in ready state
func (r *KafkaTopicReconciler) handleTopicReady(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Check if topic configuration needs to be updated
	if r.needsConfigUpdate(topic) {
		logger.Info("Updating topic configuration", "topic", topic.Name)
		if err := r.updateTopicConfig(ctx, topic, cluster); err != nil {
			logger.Error(err, "Failed to update topic configuration")
			r.Recorder.Event(topic, corev1.EventTypeWarning, "UpdateFailed", err.Error())
			return ctrl.Result{}, err
		}
		r.Recorder.Event(topic, corev1.EventTypeNormal, "Updated", "Topic configuration updated")
	}

	// Check if partition count needs to be increased
	if topic.Spec.Partitions > topic.Status.Partitions {
		logger.Info("Increasing partition count", "topic", topic.Name, "from", topic.Status.Partitions, "to", topic.Spec.Partitions)
		if err := r.increasePartitions(ctx, topic, cluster); err != nil {
			logger.Error(err, "Failed to increase partitions")
			r.Recorder.Event(topic, corev1.EventTypeWarning, "PartitionIncreaseFailed", err.Error())
			return ctrl.Result{}, err
		}
		topic.Status.Partitions = topic.Spec.Partitions
		r.Status().Update(ctx, topic)
		r.Recorder.Event(topic, corev1.EventTypeNormal, "PartitionsIncreased", fmt.Sprintf("Partitions increased to %d", topic.Spec.Partitions))
	}

	// Validate schema if configured
	if topic.Spec.Schema != nil {
		if err := r.validateSchema(ctx, topic, cluster); err != nil {
			logger.Error(err, "Schema validation failed")
			r.Recorder.Event(topic, corev1.EventTypeWarning, "SchemaValidationFailed", err.Error())
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

// handleTopicFailed handles topic in failed state
func (r *KafkaTopicReconciler) handleTopicFailed(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Attempting to recover failed topic", "topic", topic.Name)

	// Attempt to recover by recreating
	topic.Status.Phase = kafkav1.TopicPending
	if err := r.Status().Update(ctx, topic); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{Requeue: true}, nil
}

// handleDeletion handles topic deletion
func (r *KafkaTopicReconciler) handleDeletion(ctx context.Context, topic *kafkav1.KafkaTopic) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	if controllerutil.ContainsFinalizer(topic, TopicFinalizerName) {
		logger.Info("Deleting topic from Kafka cluster", "topic", topic.Name)

		// Delete the topic from Kafka
		// In a real implementation, this would use the Kafka Admin API
		if err := r.deleteTopicFromKafka(ctx, topic); err != nil {
			logger.Error(err, "Failed to delete topic from Kafka")
			return ctrl.Result{}, err
		}

		// Remove finalizer
		controllerutil.RemoveFinalizer(topic, TopicFinalizerName)
		if err := r.Update(ctx, topic); err != nil {
			return ctrl.Result{}, err
		}

		r.Recorder.Event(topic, corev1.EventTypeNormal, "Deleted", "Topic deleted from Kafka cluster")
	}

	return ctrl.Result{}, nil
}

// createTopicInKafka creates the topic in the Kafka cluster
func (r *KafkaTopicReconciler) createTopicInKafka(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) error {
	logger := log.FromContext(ctx)
	logger.Info("Creating topic in Kafka", "topic", topic.Name, "partitions", topic.Spec.Partitions, "replicationFactor", topic.Spec.ReplicationFactor)

	// TODO: Implement actual Kafka Admin API calls
	// This would use the Kafka Admin client to create the topic
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// err := adminClient.CreateTopic(topic.Name, topic.Spec.Partitions, topic.Spec.ReplicationFactor, topic.Spec.Config)

	return nil
}

// deleteTopicFromKafka deletes the topic from the Kafka cluster
func (r *KafkaTopicReconciler) deleteTopicFromKafka(ctx context.Context, topic *kafkav1.KafkaTopic) error {
	logger := log.FromContext(ctx)
	logger.Info("Deleting topic from Kafka", "topic", topic.Name)

	// TODO: Implement actual Kafka Admin API calls
	// This would use the Kafka Admin client to delete the topic
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// err := adminClient.DeleteTopic(topic.Name)

	return nil
}

// updateTopicConfig updates topic configuration
func (r *KafkaTopicReconciler) updateTopicConfig(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) error {
	logger := log.FromContext(ctx)
	logger.Info("Updating topic configuration", "topic", topic.Name)

	// TODO: Implement actual Kafka Admin API calls
	// This would use the Kafka Admin client to update topic config
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// err := adminClient.UpdateTopicConfig(topic.Name, topic.Spec.Config)

	return nil
}

// increasePartitions increases the partition count for a topic
func (r *KafkaTopicReconciler) increasePartitions(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) error {
	logger := log.FromContext(ctx)
	logger.Info("Increasing partitions", "topic", topic.Name, "to", topic.Spec.Partitions)

	// TODO: Implement actual Kafka Admin API calls
	// This would use the Kafka Admin client to increase partitions
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// err := adminClient.CreatePartitions(topic.Name, topic.Spec.Partitions)

	return nil
}

// validateSchema validates the topic schema
func (r *KafkaTopicReconciler) validateSchema(ctx context.Context, topic *kafkav1.KafkaTopic, cluster *kafkav1.KafkaCluster) error {
	logger := log.FromContext(ctx)
	logger.Info("Validating schema", "topic", topic.Name, "format", topic.Spec.Schema.Format)

	// TODO: Implement schema validation
	// This would validate the schema definition and register it with Schema Registry
	// Example:
	// schemaRegistry := schema.NewRegistry(cluster)
	// err := schemaRegistry.RegisterSchema(topic.Name, topic.Spec.Schema)

	return nil
}

// needsConfigUpdate checks if topic configuration needs update
func (r *KafkaTopicReconciler) needsConfigUpdate(topic *kafkav1.KafkaTopic) bool {
	// TODO: Compare current config with desired config
	// This would fetch the current config from Kafka and compare
	return false
}

// SetupWithManager sets up the controller with the Manager
func (r *KafkaTopicReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&kafkav1.KafkaTopic{}).
		Complete(r)
}
