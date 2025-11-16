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
package org.apache.kafka.aiops.alerting;

import java.util.List;

/**
 * Intelligent alert manager that uses ML to reduce false positives and prioritize alerts.
 */
public class IntelligentAlertManager {
    private final AlertClassifier classifier;
    private final AlertCorrelator correlator;
    private final AlertSuppressor suppressor;
    private final PriorityCalculator priorityCalculator;

    public IntelligentAlertManager() {
        this.classifier = new AlertClassifier();
        this.correlator = new AlertCorrelator();
        this.suppressor = new AlertSuppressor();
        this.priorityCalculator = new PriorityCalculator();
    }

    /**
     * Process an alert and decide how to handle it.
     *
     * @param alert The alert to process
     * @return Alert decision
     */
    public AlertDecision processAlert(Alert alert) {
        // Classify alert using ML
        AlertClassification classification = classifier.classify(alert);

        // Check if actionable
        if (!classification.isActionable()) {
            return AlertDecision.suppress(
                "Non-actionable alert: " + classification.getReason()
            );
        }

        // Correlate with other alerts
        List<Alert> correlated = correlator.findCorrelated(alert);

        // Check for duplicate or related alerts
        if (suppressor.shouldSuppress(alert, correlated)) {
            return AlertDecision.suppress("Duplicate/correlated alert");
        }

        // Calculate priority using ML
        Priority priority = priorityCalculator.calculate(
            alert,
            classification,
            correlated
        );

        // Enrich with context
        EnrichedAlert enriched = enrichAlert(alert, classification);

        // Route to appropriate channel
        NotificationChannel channel = selectChannel(priority, enriched);

        return AlertDecision.notify(channel, enriched, priority);
    }

    private EnrichedAlert enrichAlert(Alert alert, AlertClassification classification) {
        return new EnrichedAlert(alert, classification);
    }

    private NotificationChannel selectChannel(Priority priority, EnrichedAlert enriched) {
        switch (priority) {
            case CRITICAL:
                return NotificationChannel.PAGERDUTY;
            case HIGH:
                return NotificationChannel.SLACK;
            case MEDIUM:
            case LOW:
            default:
                return NotificationChannel.EMAIL;
        }
    }
}
