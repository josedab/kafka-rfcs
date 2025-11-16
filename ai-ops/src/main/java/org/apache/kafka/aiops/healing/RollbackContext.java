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

import java.util.ArrayList;
import java.util.List;

/**
 * Context for tracking actions that can be rolled back.
 */
public class RollbackContext {
    private final List<SelfHealingOrchestrator.RemediationAction> actions;

    public RollbackContext() {
        this.actions = new ArrayList<>();
    }

    public void recordAction(SelfHealingOrchestrator.RemediationAction action, ActionResult result) {
        actions.add(action);
    }

    public List<SelfHealingOrchestrator.RemediationAction> getActions() {
        return actions;
    }
}
