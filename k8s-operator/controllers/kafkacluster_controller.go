// Copyright 2025 The Apache Software Foundation
// Licensed under the Apache License, Version 2.0

package controllers

import (
	"context"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kafkav1 "github.com/apache/kafka-operator/api/v1"
	"github.com/apache/kafka-operator/pkg/autoscaler"
	"github.com/apache/kafka-operator/pkg/health"
	"github.com/apache/kafka-operator/pkg/upgrade"
)

const (
	// FinalizerName is the finalizer name for KafkaCluster
	FinalizerName = "kafka.apache.org/finalizer"

	// RequeueInterval is the default requeue interval
	RequeueInterval = 30 * time.Second
)

// KafkaClusterReconciler reconciles a KafkaCluster object
type KafkaClusterReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder

	// Components
	AutoScaler      *autoscaler.AutoScaler
	HealthChecker   *health.Checker
	UpgradeManager  *upgrade.Manager
}

// +kubebuilder:rbac:groups=kafka.apache.org,resources=kafkaclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kafka.apache.org,resources=kafkaclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=kafka.apache.org,resources=kafkaclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch

// Reconcile is part of the main kubernetes reconciliation loop
func (r *KafkaClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Fetch the KafkaCluster instance
	cluster := &kafkav1.KafkaCluster{}
	err := r.Get(ctx, req.NamespacedName, cluster)
	if err != nil {
		if errors.IsNotFound(err) {
			// Object not found, could have been deleted after reconcile request
			logger.Info("KafkaCluster resource not found. Ignoring since object must be deleted")
			return ctrl.Result{}, nil
		}
		logger.Error(err, "Failed to get KafkaCluster")
		return ctrl.Result{}, err
	}

	// Handle deletion
	if !cluster.ObjectMeta.DeletionTimestamp.IsZero() {
		return r.handleDeletion(ctx, cluster)
	}

	// Add finalizer if not present
	if !controllerutil.ContainsFinalizer(cluster, FinalizerName) {
		controllerutil.AddFinalizer(cluster, FinalizerName)
		if err := r.Update(ctx, cluster); err != nil {
			return ctrl.Result{}, err
		}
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
		logger.Error(fmt.Errorf("unknown phase: %s", cluster.Status.Phase), "Unknown cluster phase")
		return ctrl.Result{}, nil
	}
}

// handleCreation handles the initial creation of a cluster
func (r *KafkaClusterReconciler) handleCreation(ctx context.Context, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Creating new KafkaCluster")

	// Set initial status
	cluster.Status.Phase = kafkav1.ClusterPending
	cluster.Status.Replicas = 0
	cluster.Status.ReadyReplicas = 0

	if err := r.Status().Update(ctx, cluster); err != nil {
		logger.Error(err, "Failed to update KafkaCluster status")
		return ctrl.Result{}, err
	}

	r.Recorder.Event(cluster, corev1.EventTypeNormal, "Creating", "Starting cluster creation")

	return ctrl.Result{Requeue: true}, nil
}

// handlePending handles cluster in pending state
func (r *KafkaClusterReconciler) handlePending(ctx context.Context, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Handling pending KafkaCluster")

	// Create headless service for StatefulSet
	if err := r.ensureHeadlessService(ctx, cluster); err != nil {
		logger.Error(err, "Failed to create headless service")
		return ctrl.Result{}, err
	}

	// Create ConfigMap with Kafka configuration
	if err := r.ensureConfigMap(ctx, cluster); err != nil {
		logger.Error(err, "Failed to create ConfigMap")
		return ctrl.Result{}, err
	}

	// Create StatefulSet
	if err := r.ensureStatefulSet(ctx, cluster); err != nil {
		logger.Error(err, "Failed to create StatefulSet")
		return ctrl.Result{}, err
	}

	// Update status to Running
	cluster.Status.Phase = kafkav1.ClusterRunning
	cluster.Status.Replicas = cluster.Spec.Brokers.Replicas

	if err := r.Status().Update(ctx, cluster); err != nil {
		logger.Error(err, "Failed to update status")
		return ctrl.Result{}, err
	}

	r.Recorder.Event(cluster, corev1.EventTypeNormal, "Created", "Cluster resources created successfully")

	return ctrl.Result{RequeueAfter: RequeueInterval}, nil
}

// handleRunning handles cluster in running state
func (r *KafkaClusterReconciler) handleRunning(ctx context.Context, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	// Update status with current replica counts
	if err := r.updateReplicaStatus(ctx, cluster); err != nil {
		logger.Error(err, "Failed to update replica status")
		return ctrl.Result{}, err
	}

	// Check if scaling is needed
	if cluster.Spec.AutoScaling != nil && cluster.Spec.AutoScaling.Enabled {
		desiredReplicas, err := r.AutoScaler.EvaluateScaling(ctx, cluster)
		if err != nil {
			logger.Error(err, "Failed to evaluate auto-scaling")
		} else if desiredReplicas != cluster.Spec.Brokers.Replicas {
			logger.Info("Auto-scaling triggered", "current", cluster.Spec.Brokers.Replicas, "desired", desiredReplicas)
			return r.triggerScaling(ctx, cluster, desiredReplicas)
		}
	}

	// Check if upgrade is available
	if cluster.Spec.Maintenance != nil && cluster.Spec.Maintenance.AutoUpgrade != nil &&
		cluster.Spec.Maintenance.AutoUpgrade.Enabled {
		shouldUpgrade, targetVersion := r.UpgradeManager.CheckUpgrade(cluster)
		if shouldUpgrade {
			logger.Info("Auto-upgrade triggered", "current", cluster.Spec.Version, "target", targetVersion)
			return r.triggerUpgrade(ctx, cluster, targetVersion)
		}
	}

	// Perform health checks
	healthy, err := r.HealthChecker.PerformHealthChecks(ctx, cluster)
	if err != nil {
		logger.Error(err, "Health check failed")
		return r.handleUnhealthy(ctx, cluster, err)
	}

	if !healthy {
		logger.Info("Cluster is unhealthy, attempting recovery")
		return r.handleUnhealthy(ctx, cluster, fmt.Errorf("cluster unhealthy"))
	}

	// Ensure resources are in sync
	if err := r.ensureStatefulSet(ctx, cluster); err != nil {
		logger.Error(err, "Failed to sync StatefulSet")
		return ctrl.Result{}, err
	}

	// Requeue after interval
	return ctrl.Result{RequeueAfter: RequeueInterval}, nil
}

// handleScaling handles cluster in scaling state
func (r *KafkaClusterReconciler) handleScaling(ctx context.Context, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Handling scaling operation")

	// Update StatefulSet with new replica count
	if err := r.ensureStatefulSet(ctx, cluster); err != nil {
		logger.Error(err, "Failed to update StatefulSet for scaling")
		return ctrl.Result{}, err
	}

	// Check if scaling is complete
	if err := r.updateReplicaStatus(ctx, cluster); err != nil {
		return ctrl.Result{}, err
	}

	if cluster.Status.ReadyReplicas == cluster.Spec.Brokers.Replicas {
		logger.Info("Scaling completed")
		cluster.Status.Phase = kafkav1.ClusterRunning
		if err := r.Status().Update(ctx, cluster); err != nil {
			return ctrl.Result{}, err
		}
		r.Recorder.Event(cluster, corev1.EventTypeNormal, "ScalingComplete", "Scaling operation completed successfully")
	}

	return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
}

// handleUpgrading handles cluster in upgrading state
func (r *KafkaClusterReconciler) handleUpgrading(ctx context.Context, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Handling upgrade operation")

	// Perform rolling upgrade
	complete, err := r.UpgradeManager.PerformRollingUpgrade(ctx, cluster)
	if err != nil {
		logger.Error(err, "Rolling upgrade failed")
		r.Recorder.Event(cluster, corev1.EventTypeWarning, "UpgradeFailed", err.Error())
		return ctrl.Result{}, err
	}

	if complete {
		logger.Info("Upgrade completed")
		cluster.Status.Phase = kafkav1.ClusterRunning
		if err := r.Status().Update(ctx, cluster); err != nil {
			return ctrl.Result{}, err
		}
		r.Recorder.Event(cluster, corev1.EventTypeNormal, "UpgradeComplete", "Upgrade completed successfully")
		return ctrl.Result{RequeueAfter: RequeueInterval}, nil
	}

	return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
}

// handleDeletion handles cluster deletion
func (r *KafkaClusterReconciler) handleDeletion(ctx context.Context, cluster *kafkav1.KafkaCluster) (ctrl.Result, error) {
	logger := log.FromContext(ctx)

	if controllerutil.ContainsFinalizer(cluster, FinalizerName) {
		logger.Info("Performing cleanup before deletion")

		// Perform any cleanup operations here
		// For example: backup data, deregister from external systems, etc.

		// Remove finalizer
		controllerutil.RemoveFinalizer(cluster, FinalizerName)
		if err := r.Update(ctx, cluster); err != nil {
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{}, nil
}

// handleUnhealthy handles unhealthy cluster state
func (r *KafkaClusterReconciler) handleUnhealthy(ctx context.Context, cluster *kafkav1.KafkaCluster, err error) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Handling unhealthy cluster", "error", err.Error())

	// Record event
	r.Recorder.Event(cluster, corev1.EventTypeWarning, "Unhealthy", err.Error())

	// Try to recover
	// This could include restarting pods, rebalancing partitions, etc.

	return ctrl.Result{RequeueAfter: RequeueInterval}, nil
}

// triggerScaling triggers a scaling operation
func (r *KafkaClusterReconciler) triggerScaling(ctx context.Context, cluster *kafkav1.KafkaCluster, desiredReplicas int32) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Triggering scaling", "from", cluster.Spec.Brokers.Replicas, "to", desiredReplicas)

	cluster.Spec.Brokers.Replicas = desiredReplicas
	cluster.Status.Phase = kafkav1.ClusterScaling

	if err := r.Update(ctx, cluster); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.Status().Update(ctx, cluster); err != nil {
		return ctrl.Result{}, err
	}

	r.Recorder.Eventf(cluster, corev1.EventTypeNormal, "ScalingStarted", "Scaling from %d to %d replicas", cluster.Status.Replicas, desiredReplicas)

	return ctrl.Result{Requeue: true}, nil
}

// triggerUpgrade triggers an upgrade operation
func (r *KafkaClusterReconciler) triggerUpgrade(ctx context.Context, cluster *kafkav1.KafkaCluster, targetVersion string) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	logger.Info("Triggering upgrade", "from", cluster.Spec.Version, "to", targetVersion)

	cluster.Spec.Version = targetVersion
	cluster.Status.Phase = kafkav1.ClusterUpgrading

	if err := r.Update(ctx, cluster); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.Status().Update(ctx, cluster); err != nil {
		return ctrl.Result{}, err
	}

	r.Recorder.Eventf(cluster, corev1.EventTypeNormal, "UpgradeStarted", "Upgrading from %s to %s", cluster.Spec.Version, targetVersion)

	return ctrl.Result{Requeue: true}, nil
}

// updateReplicaStatus updates the replica status from the StatefulSet
func (r *KafkaClusterReconciler) updateReplicaStatus(ctx context.Context, cluster *kafkav1.KafkaCluster) error {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{
		Name:      cluster.Name,
		Namespace: cluster.Namespace,
	}, sts)
	if err != nil {
		return err
	}

	cluster.Status.Replicas = sts.Status.Replicas
	cluster.Status.ReadyReplicas = sts.Status.ReadyReplicas

	return r.Status().Update(ctx, cluster)
}

// ensureHeadlessService ensures the headless service exists
func (r *KafkaClusterReconciler) ensureHeadlessService(ctx context.Context, cluster *kafkav1.KafkaCluster) error {
	service := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cluster.Name + "-headless",
			Namespace: cluster.Namespace,
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "None",
			Selector: map[string]string{
				"app":     "kafka",
				"cluster": cluster.Name,
			},
			Ports: []corev1.ServicePort{
				{Name: "client", Port: 9092},
				{Name: "internal", Port: 9093},
			},
		},
	}

	if err := controllerutil.SetControllerReference(cluster, service, r.Scheme); err != nil {
		return err
	}

	return r.Create(ctx, service)
}

// ensureConfigMap ensures the ConfigMap exists
func (r *KafkaClusterReconciler) ensureConfigMap(ctx context.Context, cluster *kafkav1.KafkaCluster) error {
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cluster.Name + "-config",
			Namespace: cluster.Namespace,
		},
		Data: map[string]string{
			"server.properties": r.buildServerProperties(cluster),
		},
	}

	if err := controllerutil.SetControllerReference(cluster, configMap, r.Scheme); err != nil {
		return err
	}

	return r.Create(ctx, configMap)
}

// ensureStatefulSet ensures the StatefulSet exists and is up to date
func (r *KafkaClusterReconciler) ensureStatefulSet(ctx context.Context, cluster *kafkav1.KafkaCluster) error {
	// This is a simplified version - actual implementation would be more complex
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, types.NamespacedName{
		Name:      cluster.Name,
		Namespace: cluster.Namespace,
	}, sts)

	if err != nil && errors.IsNotFound(err) {
		// Create new StatefulSet
		sts = r.buildStatefulSet(cluster)
		if err := controllerutil.SetControllerReference(cluster, sts, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, sts)
	} else if err != nil {
		return err
	}

	// Update existing StatefulSet if needed
	if *sts.Spec.Replicas != cluster.Spec.Brokers.Replicas {
		sts.Spec.Replicas = &cluster.Spec.Brokers.Replicas
		return r.Update(ctx, sts)
	}

	return nil
}

// buildStatefulSet builds a StatefulSet for the cluster
func (r *KafkaClusterReconciler) buildStatefulSet(cluster *kafkav1.KafkaCluster) *appsv1.StatefulSet {
	labels := map[string]string{
		"app":     "kafka",
		"cluster": cluster.Name,
		"version": cluster.Spec.Version,
	}

	replicas := cluster.Spec.Brokers.Replicas

	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      cluster.Name,
			Namespace: cluster.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas:    &replicas,
			ServiceName: cluster.Name + "-headless",
			Selector: &metav1.LabelSelector{
				MatchLabels: labels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name:  "kafka",
							Image: fmt.Sprintf("apache/kafka:%s", cluster.Spec.Version),
							Ports: []corev1.ContainerPort{
								{Name: "client", ContainerPort: 9092},
								{Name: "internal", ContainerPort: 9093},
							},
							Resources: *cluster.Spec.Brokers.Resources,
						},
					},
				},
			},
		},
	}

	return sts
}

// buildServerProperties builds the server.properties configuration
func (r *KafkaClusterReconciler) buildServerProperties(cluster *kafkav1.KafkaCluster) string {
	// Build Kafka server.properties from cluster.Spec.Brokers.Config
	// This is simplified - actual implementation would be more comprehensive
	config := ""
	for key, value := range cluster.Spec.Brokers.Config {
		config += fmt.Sprintf("%s=%s\n", key, value)
	}
	return config
}

// SetupWithManager sets up the controller with the Manager
func (r *KafkaClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&kafkav1.KafkaCluster{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Complete(r)
}
