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
package org.apache.kafka.aiops.model;

import java.time.Instant;
import java.util.Map;

/**
 * Represents a detected anomaly in the Kafka cluster.
 */
public class Anomaly {
    private final AnomalyType type;
    private final String source;
    private final String description;
    private final double score;
    private final Map<String, Object> context;
    private final Instant timestamp;
    private TimeSeries timeSeries;

    public Anomaly(
        AnomalyType type,
        String source,
        String description,
        double score,
        Map<String, Object> context
    ) {
        this.type = type;
        this.source = source;
        this.description = description;
        this.score = score;
        this.context = context;
        this.timestamp = Instant.now();
    }

    public AnomalyType getType() {
        return type;
    }

    public String getSource() {
        return source;
    }

    public String getDescription() {
        return description;
    }

    public double getScore() {
        return score;
    }

    public Map<String, Object> getContext() {
        return context;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public TimeSeries getTimeSeries() {
        return timeSeries;
    }

    public void setTimeSeries(TimeSeries timeSeries) {
        this.timeSeries = timeSeries;
    }
}
