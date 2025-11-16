// Copyright 2025 The Apache Software Foundation
// Licensed under the Apache License, Version 2.0

package upgrade

import (
	"context"
	"fmt"
	"time"

	kafkav1 "github.com/apache/kafka-operator/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// Manager handles Kafka cluster upgrades
type Manager struct {
	client client.Client
}

// NewManager creates a new upgrade Manager
func NewManager(client client.Client) *Manager {
	return &Manager{
		client: client,
	}
}

// CheckUpgrade checks if an upgrade is available and should be performed
func (m *Manager) CheckUpgrade(cluster *kafkav1.KafkaCluster) (bool, string) {
	if cluster.Spec.Maintenance == nil || cluster.Spec.Maintenance.AutoUpgrade == nil {
		return false, ""
	}

	autoUpgrade := cluster.Spec.Maintenance.AutoUpgrade
	if !autoUpgrade.Enabled {
		return false, ""
	}

	// TODO: Implement actual version checking logic
	// This would check for available versions based on the upgrade channel
	// Example:
	// versionRegistry := version.NewRegistry()
	// latestVersion, err := versionRegistry.GetLatestVersion(autoUpgrade.Channel)
	// if err != nil {
	//     return false, ""
	// }
	// if version.Compare(latestVersion, cluster.Spec.Version) > 0 {
	//     return true, latestVersion
	// }

	return false, ""
}

// PerformRollingUpgrade performs a rolling upgrade of the cluster
func (m *Manager) PerformRollingUpgrade(ctx context.Context, cluster *kafkav1.KafkaCluster) (bool, error) {
	logger := log.FromContext(ctx)
	logger.Info("Performing rolling upgrade", "cluster", cluster.Name, "version", cluster.Spec.Version)

	// Get all broker pods
	podList := &corev1.PodList{}
	err := m.client.List(ctx, podList, client.InNamespace(cluster.Namespace), client.MatchingLabels{
		"app":     "kafka",
		"cluster": cluster.Name,
	})
	if err != nil {
		return false, err
	}

	// Determine upgrade strategy
	maxUnavailable := 1 // Default to one broker at a time

	upgradedCount := 0
	totalPods := len(podList.Items)

	// Rolling upgrade with partition reassignment
	for _, pod := range podList.Items {
		// Check if pod is already on the target version
		if pod.Labels["version"] == cluster.Spec.Version {
			upgradedCount++
			continue
		}

		logger.Info("Upgrading pod", "pod", pod.Name, "from", pod.Labels["version"], "to", cluster.Spec.Version)

		// Reassign leadership from this broker
		if err := m.reassignLeadership(ctx, cluster, &pod); err != nil {
			logger.Error(err, "Failed to reassign leadership", "pod", pod.Name)
			return false, err
		}

		// Wait for reassignment to complete
		if err := m.waitForReassignment(ctx, cluster, &pod); err != nil {
			logger.Error(err, "Failed to wait for reassignment", "pod", pod.Name)
			return false, err
		}

		// Delete pod for upgrade
		if err := m.client.Delete(ctx, &pod); err != nil {
			logger.Error(err, "Failed to delete pod", "pod", pod.Name)
			return false, err
		}

		// Wait for new pod to be ready
		if err := m.waitForPodReady(ctx, cluster, pod.Name); err != nil {
			logger.Error(err, "Failed waiting for pod to be ready", "pod", pod.Name)
			return false, err
		}

		// Verify broker joined cluster
		if err := m.verifyBrokerHealth(ctx, cluster, pod.Name); err != nil {
			logger.Error(err, "Failed to verify broker health", "pod", pod.Name)
			return false, err
		}

		upgradedCount++
		logger.Info("Pod upgraded successfully", "pod", pod.Name, "progress", fmt.Sprintf("%d/%d", upgradedCount, totalPods))

		// Only upgrade maxUnavailable pods at a time
		if upgradedCount%maxUnavailable == 0 {
			// Wait before upgrading next batch
			time.Sleep(30 * time.Second)
		}
	}

	// Check if all pods are upgraded
	complete := upgradedCount == totalPods
	logger.Info("Rolling upgrade progress", "upgraded", upgradedCount, "total", totalPods, "complete", complete)

	return complete, nil
}

// reassignLeadership reassigns partition leadership away from a broker
func (m *Manager) reassignLeadership(ctx context.Context, cluster *kafkav1.KafkaCluster, pod *corev1.Pod) error {
	logger := log.FromContext(ctx)
	logger.Info("Reassigning leadership", "pod", pod.Name)

	// TODO: Implement actual partition leadership reassignment
	// This would use the Kafka Admin client to trigger leadership reassignment
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// brokerID := extractBrokerID(pod)
	// err := adminClient.ReassignLeadership(brokerID)

	return nil
}

// waitForReassignment waits for partition reassignment to complete
func (m *Manager) waitForReassignment(ctx context.Context, cluster *kafkav1.KafkaCluster, pod *corev1.Pod) error {
	logger := log.FromContext(ctx)
	logger.Info("Waiting for reassignment", "pod", pod.Name)

	// TODO: Implement actual reassignment wait logic
	// This would poll the Kafka Admin client to check reassignment status
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// for i := 0; i < 60; i++ {
	//     if adminClient.IsReassignmentComplete() {
	//         return nil
	//     }
	//     time.Sleep(1 * time.Second)
	// }

	time.Sleep(10 * time.Second)
	return nil
}

// waitForPodReady waits for a pod to become ready
func (m *Manager) waitForPodReady(ctx context.Context, cluster *kafkav1.KafkaCluster, podName string) error {
	logger := log.FromContext(ctx)
	logger.Info("Waiting for pod to be ready", "pod", podName)

	timeout := time.After(5 * time.Minute)
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			return fmt.Errorf("timeout waiting for pod to be ready: %s", podName)

		case <-ticker.C:
			pod := &corev1.Pod{}
			err := m.client.Get(ctx, types.NamespacedName{
				Name:      podName,
				Namespace: cluster.Namespace,
			}, pod)

			if err != nil {
				logger.Info("Pod not found yet", "pod", podName)
				continue
			}

			if pod.Status.Phase == corev1.PodRunning {
				for _, condition := range pod.Status.Conditions {
					if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
						logger.Info("Pod is ready", "pod", podName)
						return nil
					}
				}
			}

			logger.Info("Pod not ready yet", "pod", podName, "phase", pod.Status.Phase)
		}
	}
}

// verifyBrokerHealth verifies that a broker is healthy and joined the cluster
func (m *Manager) verifyBrokerHealth(ctx context.Context, cluster *kafkav1.KafkaCluster, podName string) error {
	logger := log.FromContext(ctx)
	logger.Info("Verifying broker health", "pod", podName)

	// TODO: Implement actual broker health verification
	// This would use the Kafka Admin client to verify the broker joined the cluster
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// brokerID := extractBrokerID(podName)
	// metadata, err := adminClient.GetBrokerMetadata(brokerID)
	// if err != nil {
	//     return err
	// }
	// if !metadata.IsHealthy {
	//     return fmt.Errorf("broker is not healthy")
	// }

	return nil
}

// IsInMaintenanceWindow checks if the current time is within a maintenance window
func (m *Manager) IsInMaintenanceWindow(cluster *kafkav1.KafkaCluster) bool {
	if cluster.Spec.Maintenance == nil || len(cluster.Spec.Maintenance.Windows) == 0 {
		return true // No maintenance windows defined, always allow
	}

	now := time.Now()
	currentDay := now.Weekday().String()

	for _, window := range cluster.Spec.Maintenance.Windows {
		if window.Day == currentDay {
			// TODO: Parse startTime and duration to check if now is within window
			// This is a simplified check
			return true
		}
	}

	return false
}
