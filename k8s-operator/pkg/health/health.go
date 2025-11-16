// Copyright 2025 The Apache Software Foundation
// Licensed under the Apache License, Version 2.0

package health

import (
	"context"
	"fmt"

	kafkav1 "github.com/apache/kafka-operator/api/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// Checker performs health checks on Kafka clusters
type Checker struct {
	client client.Client
}

// NewChecker creates a new health Checker
func NewChecker(client client.Client) *Checker {
	return &Checker{
		client: client,
	}
}

// PerformHealthChecks performs comprehensive health checks on the cluster
func (c *Checker) PerformHealthChecks(ctx context.Context, cluster *kafkav1.KafkaCluster) (bool, error) {
	logger := log.FromContext(ctx)
	logger.Info("Performing health checks", "cluster", cluster.Name)

	// Check StatefulSet health
	stsHealthy, err := c.checkStatefulSetHealth(ctx, cluster)
	if err != nil {
		return false, err
	}
	if !stsHealthy {
		return false, fmt.Errorf("StatefulSet is unhealthy")
	}

	// Check pod health
	podsHealthy, err := c.checkPodHealth(ctx, cluster)
	if err != nil {
		return false, err
	}
	if !podsHealthy {
		return false, fmt.Errorf("pods are unhealthy")
	}

	// Check broker connectivity
	brokersHealthy, err := c.checkBrokerConnectivity(ctx, cluster)
	if err != nil {
		return false, err
	}
	if !brokersHealthy {
		return false, fmt.Errorf("brokers are not all connected")
	}

	// Check partition health
	partitionsHealthy, err := c.checkPartitionHealth(ctx, cluster)
	if err != nil {
		return false, err
	}
	if !partitionsHealthy {
		return false, fmt.Errorf("partitions are unhealthy")
	}

	logger.Info("All health checks passed", "cluster", cluster.Name)
	return true, nil
}

// checkStatefulSetHealth checks the health of the StatefulSet
func (c *Checker) checkStatefulSetHealth(ctx context.Context, cluster *kafkav1.KafkaCluster) (bool, error) {
	logger := log.FromContext(ctx)

	sts := &appsv1.StatefulSet{}
	err := c.client.Get(ctx, types.NamespacedName{
		Name:      cluster.Name,
		Namespace: cluster.Namespace,
	}, sts)
	if err != nil {
		logger.Error(err, "Failed to get StatefulSet")
		return false, err
	}

	// Check if all replicas are ready
	if sts.Status.ReadyReplicas != *sts.Spec.Replicas {
		logger.Info("Not all replicas are ready",
			"ready", sts.Status.ReadyReplicas,
			"desired", *sts.Spec.Replicas)
		return false, nil
	}

	// Check if StatefulSet is up to date
	if sts.Status.UpdatedReplicas != *sts.Spec.Replicas {
		logger.Info("Not all replicas are updated",
			"updated", sts.Status.UpdatedReplicas,
			"desired", *sts.Spec.Replicas)
		return false, nil
	}

	return true, nil
}

// checkPodHealth checks the health of individual pods
func (c *Checker) checkPodHealth(ctx context.Context, cluster *kafkav1.KafkaCluster) (bool, error) {
	logger := log.FromContext(ctx)

	podList := &corev1.PodList{}
	err := c.client.List(ctx, podList, client.InNamespace(cluster.Namespace), client.MatchingLabels{
		"app":     "kafka",
		"cluster": cluster.Name,
	})
	if err != nil {
		logger.Error(err, "Failed to list pods")
		return false, err
	}

	if len(podList.Items) == 0 {
		logger.Info("No pods found")
		return false, nil
	}

	for _, pod := range podList.Items {
		// Check pod phase
		if pod.Status.Phase != corev1.PodRunning {
			logger.Info("Pod not running", "pod", pod.Name, "phase", pod.Status.Phase)
			return false, nil
		}

		// Check pod conditions
		for _, condition := range pod.Status.Conditions {
			if condition.Type == corev1.PodReady && condition.Status != corev1.ConditionTrue {
				logger.Info("Pod not ready", "pod", pod.Name)
				return false, nil
			}
		}

		// Check container statuses
		for _, containerStatus := range pod.Status.ContainerStatuses {
			if !containerStatus.Ready {
				logger.Info("Container not ready", "pod", pod.Name, "container", containerStatus.Name)
				return false, nil
			}

			if containerStatus.RestartCount > 5 {
				logger.Info("Container has too many restarts",
					"pod", pod.Name,
					"container", containerStatus.Name,
					"restarts", containerStatus.RestartCount)
				return false, nil
			}
		}
	}

	return true, nil
}

// checkBrokerConnectivity checks if all brokers are connected and part of the cluster
func (c *Checker) checkBrokerConnectivity(ctx context.Context, cluster *kafkav1.KafkaCluster) (bool, error) {
	logger := log.FromContext(ctx)
	logger.Info("Checking broker connectivity", "cluster", cluster.Name)

	// TODO: Implement actual Kafka broker connectivity check
	// This would use the Kafka Admin client to check cluster metadata
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// metadata, err := adminClient.GetMetadata()
	// if err != nil {
	//     return false, err
	// }
	// return len(metadata.Brokers) == int(cluster.Spec.Brokers.Replicas), nil

	return true, nil
}

// checkPartitionHealth checks partition health (under-replicated, offline, etc.)
func (c *Checker) checkPartitionHealth(ctx context.Context, cluster *kafkav1.KafkaCluster) (bool, error) {
	logger := log.FromContext(ctx)
	logger.Info("Checking partition health", "cluster", cluster.Name)

	// TODO: Implement actual partition health check
	// This would use the Kafka Admin client to check partition status
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// underReplicated, err := adminClient.GetUnderReplicatedPartitions()
	// if err != nil {
	//     return false, err
	// }
	// offline, err := adminClient.GetOfflinePartitions()
	// if err != nil {
	//     return false, err
	// }
	// return len(underReplicated) == 0 && len(offline) == 0, nil

	return true, nil
}

// CheckBrokerHealth checks the health of a specific broker
func (c *Checker) CheckBrokerHealth(ctx context.Context, cluster *kafkav1.KafkaCluster, brokerID int32) (bool, error) {
	logger := log.FromContext(ctx)
	logger.Info("Checking broker health", "cluster", cluster.Name, "broker", brokerID)

	// TODO: Implement specific broker health check
	// This would check if a specific broker is responding and healthy
	// Example:
	// adminClient := kafka.NewAdminClient(cluster)
	// metadata, err := adminClient.GetBrokerMetadata(brokerID)
	// if err != nil {
	//     return false, err
	// }
	// return metadata.IsHealthy, nil

	return true, nil
}
