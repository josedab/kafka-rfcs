// Copyright 2025 The Apache Software Foundation
// Licensed under the Apache License, Version 2.0

package autoscaler

import (
	"context"
	"fmt"
	"math"

	kafkav1 "github.com/apache/kafka-operator/api/v1"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// MetricsInterface defines the interface for fetching metrics
type MetricsInterface interface {
	GetConsumerLag(ctx context.Context, cluster *kafkav1.KafkaCluster) (float64, error)
	GetThroughput(ctx context.Context, cluster *kafkav1.KafkaCluster) (float64, error)
	GetAverageCPU(ctx context.Context, cluster *kafkav1.KafkaCluster) (float64, error)
	GetAverageMemory(ctx context.Context, cluster *kafkav1.KafkaCluster) (float64, error)
}

// AutoScaler implements auto-scaling logic
type AutoScaler struct {
	metricsClient MetricsInterface
}

// NewAutoScaler creates a new AutoScaler
func NewAutoScaler(metricsClient MetricsInterface) *AutoScaler {
	return &AutoScaler{
		metricsClient: metricsClient,
	}
}

// EvaluateScaling evaluates whether scaling is needed and returns the desired replica count
func (a *AutoScaler) EvaluateScaling(ctx context.Context, cluster *kafkav1.KafkaCluster) (int32, error) {
	logger := log.FromContext(ctx)

	if cluster.Spec.AutoScaling == nil || !cluster.Spec.AutoScaling.Enabled {
		return cluster.Spec.Brokers.Replicas, nil
	}

	currentReplicas := cluster.Status.Replicas
	if currentReplicas == 0 {
		currentReplicas = cluster.Spec.Brokers.Replicas
	}

	desiredReplicas := currentReplicas

	// Evaluate each metric
	for _, metric := range cluster.Spec.AutoScaling.Metrics {
		calculatedReplicas, err := a.evaluateMetric(ctx, cluster, metric, currentReplicas)
		if err != nil {
			logger.Error(err, "Failed to evaluate metric", "type", metric.Type)
			continue
		}

		// Take the maximum desired replicas across all metrics
		if calculatedReplicas > desiredReplicas {
			desiredReplicas = calculatedReplicas
		}
	}

	// Apply min/max constraints
	desiredReplicas = a.applyConstraints(cluster, desiredReplicas)

	// Apply scaling behavior policies
	desiredReplicas = a.applyScalingBehavior(cluster, currentReplicas, desiredReplicas)

	logger.Info("Scaling evaluation complete",
		"current", currentReplicas,
		"desired", desiredReplicas,
		"min", cluster.Spec.AutoScaling.MinReplicas,
		"max", cluster.Spec.AutoScaling.MaxReplicas)

	return desiredReplicas, nil
}

// evaluateMetric evaluates a single metric and returns the desired replica count
func (a *AutoScaler) evaluateMetric(ctx context.Context, cluster *kafkav1.KafkaCluster, metric kafkav1.AutoScalingMetric, currentReplicas int32) (int32, error) {
	logger := log.FromContext(ctx)

	switch metric.Type {
	case kafkav1.MetricTypeConsumerLag:
		return a.evaluateConsumerLag(ctx, cluster, metric, currentReplicas)

	case kafkav1.MetricTypeThroughput:
		return a.evaluateThroughput(ctx, cluster, metric, currentReplicas)

	case kafkav1.MetricTypeCPU:
		return a.evaluateCPU(ctx, cluster, metric, currentReplicas)

	case kafkav1.MetricTypeMemory:
		return a.evaluateMemory(ctx, cluster, metric, currentReplicas)

	default:
		logger.Info("Unknown metric type", "type", metric.Type)
		return currentReplicas, fmt.Errorf("unknown metric type: %s", metric.Type)
	}
}

// evaluateConsumerLag evaluates consumer lag metric
func (a *AutoScaler) evaluateConsumerLag(ctx context.Context, cluster *kafkav1.KafkaCluster, metric kafkav1.AutoScalingMetric, currentReplicas int32) (int32, error) {
	if metric.Threshold == nil {
		return currentReplicas, fmt.Errorf("threshold not set for consumer lag metric")
	}

	maxLag, err := a.metricsClient.GetConsumerLag(ctx, cluster)
	if err != nil {
		return currentReplicas, err
	}

	threshold := *metric.Threshold

	if maxLag > threshold {
		// Scale up based on lag
		// If lag is 2x threshold, double the replicas
		scaleFactor := maxLag / threshold
		desiredReplicas := int32(math.Ceil(float64(currentReplicas) * scaleFactor))
		return desiredReplicas, nil
	}

	// If lag is very low, consider scaling down
	if maxLag < threshold*0.3 && currentReplicas > cluster.Spec.AutoScaling.MinReplicas {
		return currentReplicas - 1, nil
	}

	return currentReplicas, nil
}

// evaluateThroughput evaluates throughput metric
func (a *AutoScaler) evaluateThroughput(ctx context.Context, cluster *kafkav1.KafkaCluster, metric kafkav1.AutoScalingMetric, currentReplicas int32) (int32, error) {
	if metric.TargetMBps == nil {
		return currentReplicas, fmt.Errorf("targetMBps not set for throughput metric")
	}

	currentMBps, err := a.metricsClient.GetThroughput(ctx, cluster)
	if err != nil {
		return currentReplicas, err
	}

	targetPerBroker := *metric.TargetMBps

	// Calculate needed replicas based on total throughput
	neededReplicas := int32(math.Ceil(currentMBps / targetPerBroker))

	// Add buffer (20% extra capacity)
	neededReplicas = int32(math.Ceil(float64(neededReplicas) * 1.2))

	return neededReplicas, nil
}

// evaluateCPU evaluates CPU utilization metric
func (a *AutoScaler) evaluateCPU(ctx context.Context, cluster *kafkav1.KafkaCluster, metric kafkav1.AutoScalingMetric, currentReplicas int32) (int32, error) {
	if metric.TargetPercentage == nil {
		return currentReplicas, fmt.Errorf("targetPercentage not set for CPU metric")
	}

	avgCPU, err := a.metricsClient.GetAverageCPU(ctx, cluster)
	if err != nil {
		return currentReplicas, err
	}

	targetPercentage := *metric.TargetPercentage

	if avgCPU > targetPercentage {
		// Scale up
		scaleFactor := avgCPU / targetPercentage
		desiredReplicas := int32(math.Ceil(float64(currentReplicas) * scaleFactor))
		return desiredReplicas, nil
	} else if avgCPU < targetPercentage*0.5 && currentReplicas > cluster.Spec.AutoScaling.MinReplicas {
		// Scale down if CPU is under 50% of target
		return currentReplicas - 1, nil
	}

	return currentReplicas, nil
}

// evaluateMemory evaluates memory utilization metric
func (a *AutoScaler) evaluateMemory(ctx context.Context, cluster *kafkav1.KafkaCluster, metric kafkav1.AutoScalingMetric, currentReplicas int32) (int32, error) {
	if metric.TargetPercentage == nil {
		return currentReplicas, fmt.Errorf("targetPercentage not set for memory metric")
	}

	avgMemory, err := a.metricsClient.GetAverageMemory(ctx, cluster)
	if err != nil {
		return currentReplicas, err
	}

	targetPercentage := *metric.TargetPercentage

	if avgMemory > targetPercentage {
		// Scale up
		scaleFactor := avgMemory / targetPercentage
		desiredReplicas := int32(math.Ceil(float64(currentReplicas) * scaleFactor))
		return desiredReplicas, nil
	} else if avgMemory < targetPercentage*0.5 && currentReplicas > cluster.Spec.AutoScaling.MinReplicas {
		// Scale down if memory is under 50% of target
		return currentReplicas - 1, nil
	}

	return currentReplicas, nil
}

// applyConstraints applies min/max replica constraints
func (a *AutoScaler) applyConstraints(cluster *kafkav1.KafkaCluster, desiredReplicas int32) int32 {
	minReplicas := cluster.Spec.AutoScaling.MinReplicas
	maxReplicas := cluster.Spec.AutoScaling.MaxReplicas

	if desiredReplicas < minReplicas {
		return minReplicas
	}
	if desiredReplicas > maxReplicas {
		return maxReplicas
	}
	return desiredReplicas
}

// applyScalingBehavior applies scaling behavior policies
func (a *AutoScaler) applyScalingBehavior(cluster *kafkav1.KafkaCluster, currentReplicas, desiredReplicas int32) int32 {
	if cluster.Spec.AutoScaling.Behavior == nil {
		return desiredReplicas
	}

	if desiredReplicas > currentReplicas {
		// Scale up
		return a.applyScaleUpPolicies(cluster, currentReplicas, desiredReplicas)
	} else if desiredReplicas < currentReplicas {
		// Scale down
		return a.applyScaleDownPolicies(cluster, currentReplicas, desiredReplicas)
	}

	return desiredReplicas
}

// applyScaleUpPolicies applies scale-up policies
func (a *AutoScaler) applyScaleUpPolicies(cluster *kafkav1.KafkaCluster, currentReplicas, desiredReplicas int32) int32 {
	if cluster.Spec.AutoScaling.Behavior.ScaleUp == nil {
		return desiredReplicas
	}

	scaleUp := cluster.Spec.AutoScaling.Behavior.ScaleUp
	maxIncrease := desiredReplicas - currentReplicas

	// Apply policies to limit the increase
	for _, policy := range scaleUp.Policies {
		var policyLimit int32
		if policy.Type == kafkav1.ScalingPolicyPercent {
			// Limit by percentage
			policyLimit = int32(math.Ceil(float64(currentReplicas) * float64(policy.Value) / 100.0))
		} else if policy.Type == kafkav1.ScalingPolicyPods {
			// Limit by absolute number
			policyLimit = policy.Value
		}

		if policyLimit < maxIncrease {
			maxIncrease = policyLimit
		}
	}

	return currentReplicas + maxIncrease
}

// applyScaleDownPolicies applies scale-down policies
func (a *AutoScaler) applyScaleDownPolicies(cluster *kafkav1.KafkaCluster, currentReplicas, desiredReplicas int32) int32 {
	if cluster.Spec.AutoScaling.Behavior.ScaleDown == nil {
		return desiredReplicas
	}

	scaleDown := cluster.Spec.AutoScaling.Behavior.ScaleDown
	maxDecrease := currentReplicas - desiredReplicas

	// Apply policies to limit the decrease
	for _, policy := range scaleDown.Policies {
		var policyLimit int32
		if policy.Type == kafkav1.ScalingPolicyPercent {
			// Limit by percentage
			policyLimit = int32(math.Ceil(float64(currentReplicas) * float64(policy.Value) / 100.0))
		} else if policy.Type == kafkav1.ScalingPolicyPods {
			// Limit by absolute number
			policyLimit = policy.Value
		}

		if policyLimit < maxDecrease {
			maxDecrease = policyLimit
		}
	}

	return currentReplicas - maxDecrease
}
