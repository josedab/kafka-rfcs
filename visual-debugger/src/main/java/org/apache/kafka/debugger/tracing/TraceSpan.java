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
package org.apache.kafka.debugger.tracing;

import java.util.ArrayList;
import java.util.List;

/**
 * Represents a single span in a distributed trace
 */
public class TraceSpan {
    private final String spanId;
    private final String operationName;
    private final String nodeId;
    private final long startTime;
    private final long endTime;
    private long duration;
    private String error;
    private final List<String> warnings;

    public TraceSpan(String spanId, String operationName, String nodeId, long startTime, long endTime) {
        this.spanId = spanId;
        this.operationName = operationName;
        this.nodeId = nodeId;
        this.startTime = startTime;
        this.endTime = endTime;
        this.warnings = new ArrayList<>();
    }

    public String getSpanId() {
        return spanId;
    }

    public String getOperationName() {
        return operationName;
    }

    public String getNodeId() {
        return nodeId;
    }

    public long getStartTime() {
        return startTime;
    }

    public long getEndTime() {
        return endTime;
    }

    public long getDuration() {
        return duration;
    }

    public void setDuration(long duration) {
        this.duration = duration;
    }

    public String getError() {
        return error;
    }

    public void setError(String error) {
        this.error = error;
    }

    public boolean hasError() {
        return error != null;
    }

    public List<String> getWarnings() {
        return warnings;
    }

    public void addWarning(String warning) {
        warnings.add(warning);
    }

    public boolean hasWarnings() {
        return !warnings.isEmpty();
    }
}
