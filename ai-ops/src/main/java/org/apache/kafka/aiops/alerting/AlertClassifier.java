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
 * Classifier for alerts using BERT models.
 */
public class AlertClassifier {
    private final BertModel bertModel;

    public AlertClassifier() {
        this.bertModel = new BertModel();
    }

    /**
     * Classify an alert.
     *
     * @param alert The alert to classify
     * @return Classification result
     */
    public AlertClassification classify(Alert alert) {
        // Prepare alert text
        String alertText = formatAlert(alert);

        // Tokenize
        TokenizedInput input = bertModel.tokenize(alertText);

        // Run BERT inference
        float[] embeddings = bertModel.encode(input);

        // Classify using fine-tuned classifier head
        float[] logits = classifierHead(embeddings);

        // Get classification
        int classId = argmax(logits);
        float confidence = softmax(logits)[classId];

        return new AlertClassification(
            AlertClass.values()[classId],
            confidence,
            extractFeatures(embeddings)
        );
    }

    private String formatAlert(Alert alert) {
        return alert.getMessage();
    }

    private float[] classifierHead(float[] embeddings) {
        // Classifier head for alert classification
        return new float[AlertClass.values().length];
    }

    private int argmax(float[] array) {
        int maxIdx = 0;
        for (int i = 1; i < array.length; i++) {
            if (array[i] > array[maxIdx]) {
                maxIdx = i;
            }
        }
        return maxIdx;
    }

    private float[] softmax(float[] logits) {
        float[] result = new float[logits.length];
        float sum = 0.0f;
        for (float logit : logits) {
            sum += Math.exp(logit);
        }
        for (int i = 0; i < logits.length; i++) {
            result[i] = (float) (Math.exp(logits[i]) / sum);
        }
        return result;
    }

    private float[] extractFeatures(float[] embeddings) {
        return embeddings;
    }
}
