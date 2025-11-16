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
package org.apache.kafka.aiops.rootcause;

import java.util.List;
import java.util.Map;

/**
 * Result of a root cause analysis.
 */
public class RootCauseAnalysis {
    private final Map<String, Double> rootCauses;
    private final List<HistoricalIncident> similarIncidents;
    private final List<RemediationAction> suggestedActions;
    private final String explanation;

    public RootCauseAnalysis(
        Map<String, Double> rootCauses,
        List<HistoricalIncident> similarIncidents,
        List<RemediationAction> suggestedActions,
        String explanation
    ) {
        this.rootCauses = rootCauses;
        this.similarIncidents = similarIncidents;
        this.suggestedActions = suggestedActions;
        this.explanation = explanation;
    }

    public Map<String, Double> getRootCauses() {
        return rootCauses;
    }

    public List<HistoricalIncident> getSimilarIncidents() {
        return similarIncidents;
    }

    public List<RemediationAction> getSuggestedActions() {
        return suggestedActions;
    }

    public String getExplanation() {
        return explanation;
    }
}
