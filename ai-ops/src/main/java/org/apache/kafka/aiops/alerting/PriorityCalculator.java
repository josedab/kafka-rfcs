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
 * Calculates alert priority using ML.
 */
public class PriorityCalculator {
    public Priority calculate(Alert alert, AlertClassification classification, List<Alert> correlated) {
        // Calculate priority based on alert characteristics
        if (classification.getConfidence() > 0.9) {
            return Priority.CRITICAL;
        } else if (classification.getConfidence() > 0.7) {
            return Priority.HIGH;
        } else if (classification.getConfidence() > 0.5) {
            return Priority.MEDIUM;
        } else {
            return Priority.LOW;
        }
    }
}
