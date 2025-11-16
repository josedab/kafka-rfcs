/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.connect.cdc.monitoring;

import org.apache.kafka.connect.cdc.CapturePosition;
import org.apache.kafka.connect.cdc.DatabaseCaptureAgent;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Monitors CDC agents and tracks metrics.
 */
public class CDCMonitor {
    private final Map<String, CDCMetrics> metrics;
    private final AlertManager alertManager;

    public CDCMonitor() {
        this.metrics = new ConcurrentHashMap<>();
        this.alertManager = new AlertManager();
    }

    /**
     * Monitor a CDC agent.
     */
    public void monitorCDC(String agentId, DatabaseCaptureAgent agent) {
        CDCMetrics agentMetrics = new CDCMetrics(agentId);
        metrics.put(agentId, agentMetrics);

        // Set up health checks
        setupHealthChecks(agentId, agent);

        // Set up alert rules
        setupAlertRules(agentId);
    }

    /**
     * Record an event processed.
     */
    public void recordEvent(String agentId) {
        CDCMetrics agentMetrics = metrics.get(agentId);
        if (agentMetrics != null) {
            agentMetrics.incrementEventsProcessed();
        }
    }

    /**
     * Record an error.
     */
    public void recordError(String agentId) {
        CDCMetrics agentMetrics = metrics.get(agentId);
        if (agentMetrics != null) {
            agentMetrics.incrementErrors();
        }
    }

    /**
     * Get metrics for an agent.
     */
    public CDCMetrics getMetrics(String agentId) {
        return metrics.get(agentId);
    }

    /**
     * Calculate lag for an agent.
     */
    public long calculateLag(CapturePosition current, CapturePosition head) {
        // This is a simplified implementation
        // Real implementation would compare positions and calculate time difference
        return 0;
    }

    private void setupHealthChecks(String agentId, DatabaseCaptureAgent agent) {
        // Database connection health check
        HealthCheck dbConnectionCheck = () -> {
            if (agent.isDatabaseConnected()) {
                return HealthCheckResult.healthy();
            }
            return HealthCheckResult.unhealthy("Database disconnected");
        };

        // Lag health check
        HealthCheck lagCheck = () -> {
            CapturePosition current = agent.getCurrentPosition();
            CapturePosition head = agent.getDatabaseHead();
            long lagSeconds = calculateLag(current, head);

            if (lagSeconds > 60) {
                return HealthCheckResult.unhealthy("Lag too high: " + lagSeconds);
            }
            return HealthCheckResult.healthy();
        };
    }

    private void setupAlertRules(String agentId) {
        // High lag alert
        alertManager.addRule(new AlertRule(
            "HighCDCLag_" + agentId,
            () -> {
                CDCMetrics m = metrics.get(agentId);
                return m != null && m.getLag() > 60;
            },
            AlertSeverity.WARNING,
            "CDC lag exceeds 60 seconds for agent " + agentId
        ));

        // Error rate alert
        alertManager.addRule(new AlertRule(
            "HighErrorRate_" + agentId,
            () -> {
                CDCMetrics m = metrics.get(agentId);
                return m != null && m.getErrorRate() > 10;
            },
            AlertSeverity.CRITICAL,
            "High error rate for agent " + agentId
        ));
    }

    /**
     * Metrics for a CDC agent.
     */
    public static class CDCMetrics {
        private final String agentId;
        private final AtomicLong eventsProcessed = new AtomicLong(0);
        private final AtomicLong errors = new AtomicLong(0);
        private volatile long lag = 0;

        public CDCMetrics(String agentId) {
            this.agentId = agentId;
        }

        public void incrementEventsProcessed() {
            eventsProcessed.incrementAndGet();
        }

        public void incrementErrors() {
            errors.incrementAndGet();
        }

        public long getEventsProcessed() {
            return eventsProcessed.get();
        }

        public long getErrors() {
            return errors.get();
        }

        public double getErrorRate() {
            long total = eventsProcessed.get();
            return total > 0 ? (errors.get() * 100.0 / total) : 0;
        }

        public long getLag() {
            return lag;
        }

        public void setLag(long lag) {
            this.lag = lag;
        }
    }

    /**
     * Health check interface.
     */
    public interface HealthCheck {
        HealthCheckResult check();
    }

    /**
     * Result of a health check.
     */
    public static class HealthCheckResult {
        private final boolean healthy;
        private final String message;

        private HealthCheckResult(boolean healthy, String message) {
            this.healthy = healthy;
            this.message = message;
        }

        public static HealthCheckResult healthy() {
            return new HealthCheckResult(true, "OK");
        }

        public static HealthCheckResult unhealthy(String message) {
            return new HealthCheckResult(false, message);
        }

        public boolean isHealthy() {
            return healthy;
        }

        public String getMessage() {
            return message;
        }
    }

    /**
     * Manages alerts.
     */
    public static class AlertManager {
        private final Map<String, AlertRule> rules = new ConcurrentHashMap<>();

        public void addRule(AlertRule rule) {
            rules.put(rule.getName(), rule);
        }

        public void checkAlerts() {
            for (AlertRule rule : rules.values()) {
                if (rule.shouldAlert()) {
                    fireAlert(rule);
                }
            }
        }

        private void fireAlert(AlertRule rule) {
            // In a real implementation, this would send alerts via email, Slack, etc.
            System.err.println("[ALERT] " + rule.getSeverity() + ": " + rule.getMessage());
        }
    }

    /**
     * Alert rule.
     */
    public static class AlertRule {
        private final String name;
        private final AlertCondition condition;
        private final AlertSeverity severity;
        private final String message;

        public AlertRule(String name, AlertCondition condition, AlertSeverity severity, String message) {
            this.name = name;
            this.condition = condition;
            this.severity = severity;
            this.message = message;
        }

        public String getName() {
            return name;
        }

        public boolean shouldAlert() {
            return condition.check();
        }

        public AlertSeverity getSeverity() {
            return severity;
        }

        public String getMessage() {
            return message;
        }
    }

    /**
     * Alert condition.
     */
    public interface AlertCondition {
        boolean check();
    }

    /**
     * Alert severity levels.
     */
    public enum AlertSeverity {
        INFO,
        WARNING,
        CRITICAL
    }
}
