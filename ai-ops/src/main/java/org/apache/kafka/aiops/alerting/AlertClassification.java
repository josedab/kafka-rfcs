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
 * Result of alert classification.
 */
public class AlertClassification {
    private final AlertClass alertClass;
    private final float confidence;
    private final float[] features;

    public AlertClassification(AlertClass alertClass, float confidence, float[] features) {
        this.alertClass = alertClass;
        this.confidence = confidence;
        this.features = features;
    }

    public boolean isActionable() {
        return alertClass != AlertClass.FALSE_POSITIVE && confidence > 0.7;
    }

    public String getReason() {
        return "Classified as " + alertClass + " with confidence " + confidence;
    }

    public AlertClass getAlertClass() {
        return alertClass;
    }

    public float getConfidence() {
        return confidence;
    }
}
