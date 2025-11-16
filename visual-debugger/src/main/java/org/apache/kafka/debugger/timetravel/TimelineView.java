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
package org.apache.kafka.debugger.timetravel;

import java.util.List;

/**
 * View of timeline with annotations
 */
public class TimelineView {
    private final List<TimePoint> timeline;
    private final List<Annotation> annotations;

    public TimelineView(List<TimePoint> timeline, List<Annotation> annotations) {
        this.timeline = timeline;
        this.annotations = annotations;
    }

    public List<TimePoint> getTimeline() {
        return timeline;
    }

    public List<Annotation> getAnnotations() {
        return annotations;
    }
}

class TimePoint {
    private final long timestamp;
    private final long messageCount;
    private final double avgLatency;
    private final double p99Latency;

    public TimePoint(long timestamp, long messageCount, double avgLatency, double p99Latency) {
        this.timestamp = timestamp;
        this.messageCount = messageCount;
        this.avgLatency = avgLatency;
        this.p99Latency = p99Latency;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public long getMessageCount() {
        return messageCount;
    }

    public double getAvgLatency() {
        return avgLatency;
    }

    public double getP99Latency() {
        return p99Latency;
    }
}

class Annotation {
    private final long timestamp;
    private final String message;
    private final AnnotationType type;

    public Annotation(long timestamp, String message, AnnotationType type) {
        this.timestamp = timestamp;
        this.message = message;
        this.type = type;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public String getMessage() {
        return message;
    }

    public AnnotationType getType() {
        return type;
    }
}

enum AnnotationType {
    INFO,
    WARNING,
    ERROR
}

class TimeRange {
    private final long start;
    private final long end;

    public TimeRange(long start, long end) {
        this.start = start;
        this.end = end;
    }

    public long getStart() {
        return start;
    }

    public long getEnd() {
        return end;
    }
}
