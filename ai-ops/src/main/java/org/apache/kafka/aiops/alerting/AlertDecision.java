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

/**
 * Decision on how to handle an alert.
 */
public class AlertDecision {
    private final AlertAction action;
    private final String reason;
    private final NotificationChannel channel;
    private final EnrichedAlert enrichedAlert;
    private final Priority priority;

    private AlertDecision(
        AlertAction action,
        String reason,
        NotificationChannel channel,
        EnrichedAlert enrichedAlert,
        Priority priority
    ) {
        this.action = action;
        this.reason = reason;
        this.channel = channel;
        this.enrichedAlert = enrichedAlert;
        this.priority = priority;
    }

    public static AlertDecision suppress(String reason) {
        return new AlertDecision(AlertAction.SUPPRESS, reason, null, null, null);
    }

    public static AlertDecision notify(NotificationChannel channel, EnrichedAlert alert, Priority priority) {
        return new AlertDecision(AlertAction.NOTIFY, "Alert is actionable", channel, alert, priority);
    }

    public AlertAction getAction() {
        return action;
    }

    public String getReason() {
        return reason;
    }

    public NotificationChannel getChannel() {
        return channel;
    }

    public EnrichedAlert getEnrichedAlert() {
        return enrichedAlert;
    }

    public Priority getPriority() {
        return priority;
    }

    public enum AlertAction {
        SUPPRESS,
        NOTIFY
    }
}
