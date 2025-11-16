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
package org.apache.kafka.aiops.learning;

import java.time.Duration;

/**
 * Represents an incident for learning purposes.
 */
public class Incident {
    private final String id;
    private final String description;
    private final boolean autoResolved;
    private final Duration resolutionTime;
    private final Impact impact;
    private final boolean humanIntervention;
    private final boolean dataLoss;
    private final String state;
    private final String action;
    private final String nextState;

    public Incident(
        String id,
        String description,
        boolean autoResolved,
        Duration resolutionTime,
        Impact impact,
        boolean humanIntervention,
        boolean dataLoss,
        String state,
        String action,
        String nextState
    ) {
        this.id = id;
        this.description = description;
        this.autoResolved = autoResolved;
        this.resolutionTime = resolutionTime;
        this.impact = impact;
        this.humanIntervention = humanIntervention;
        this.dataLoss = dataLoss;
        this.state = state;
        this.action = action;
        this.nextState = nextState;
    }

    public String getId() {
        return id;
    }

    public String getDescription() {
        return description;
    }

    public boolean wasAutoResolved() {
        return autoResolved;
    }

    public Duration getResolutionTime() {
        return resolutionTime;
    }

    public Impact getImpact() {
        return impact;
    }

    public boolean requiredHumanIntervention() {
        return humanIntervention;
    }

    public boolean causedDataLoss() {
        return dataLoss;
    }

    public String getState() {
        return state;
    }

    public String getAction() {
        return action;
    }

    public String getNextState() {
        return nextState;
    }
}
