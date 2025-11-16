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

/**
 * Metrics for a message trace
 */
public class TraceMetrics {
    private final int spanCount;
    private final long totalDuration;
    private final long averageDuration;
    private final long maxDuration;
    private final int errorCount;

    public TraceMetrics(int spanCount, long totalDuration, long averageDuration, long maxDuration, int errorCount) {
        this.spanCount = spanCount;
        this.totalDuration = totalDuration;
        this.averageDuration = averageDuration;
        this.maxDuration = maxDuration;
        this.errorCount = errorCount;
    }

    public int getSpanCount() {
        return spanCount;
    }

    public long getTotalDuration() {
        return totalDuration;
    }

    public long getAverageDuration() {
        return averageDuration;
    }

    public long getMaxDuration() {
        return maxDuration;
    }

    public int getErrorCount() {
        return errorCount;
    }

    public boolean hasErrors() {
        return errorCount > 0;
    }
}
