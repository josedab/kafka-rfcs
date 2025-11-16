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
package org.apache.kafka.aiops.healing;

import java.util.List;

/**
 * Result of a self-healing attempt.
 */
public class HealingResult {
    private final HealingStatus status;
    private final List<SelfHealingOrchestrator.RemediationAction> actionsExecuted;
    private final String message;

    private HealingResult(
        HealingStatus status,
        List<SelfHealingOrchestrator.RemediationAction> actionsExecuted,
        String message
    ) {
        this.status = status;
        this.actionsExecuted = actionsExecuted;
        this.message = message;
    }

    public static HealingResult success(List<SelfHealingOrchestrator.RemediationAction> actions) {
        return new HealingResult(HealingStatus.SUCCESS, actions, "Healing completed successfully");
    }

    public static HealingResult failure(Exception e) {
        return new HealingResult(HealingStatus.FAILURE, List.of(), "Healing failed: " + e.getMessage());
    }

    public static HealingResult partial(List<SelfHealingOrchestrator.RemediationAction> actions) {
        return new HealingResult(HealingStatus.PARTIAL, actions, "Healing partially completed");
    }

    public static HealingResult unsafe(List<String> risks) {
        return new HealingResult(HealingStatus.UNSAFE, List.of(), "Healing deemed unsafe: " + String.join(", ", risks));
    }

    public HealingStatus getStatus() {
        return status;
    }

    public List<SelfHealingOrchestrator.RemediationAction> getActionsExecuted() {
        return actionsExecuted;
    }

    public String getMessage() {
        return message;
    }

    public enum HealingStatus {
        SUCCESS,
        FAILURE,
        PARTIAL,
        UNSAFE
    }
}
