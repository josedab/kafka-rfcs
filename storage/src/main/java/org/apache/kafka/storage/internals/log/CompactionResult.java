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
package org.apache.kafka.storage.internals.log;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Result of a compaction task execution.
 */
public class CompactionResult {
    private final CompactionTask task;
    private final List<LogSegment> outputSegments;
    private final long bytesRead;
    private final long bytesWritten;
    private final long recordsProcessed;
    private final long recordsRetained;
    private final long durationMs;
    private final boolean successful;
    private final String errorMessage;

    private CompactionResult(Builder builder) {
        this.task = Objects.requireNonNull(builder.task, "task cannot be null");
        this.outputSegments = builder.outputSegments != null ?
            Collections.unmodifiableList(builder.outputSegments) : Collections.emptyList();
        this.bytesRead = builder.bytesRead;
        this.bytesWritten = builder.bytesWritten;
        this.recordsProcessed = builder.recordsProcessed;
        this.recordsRetained = builder.recordsRetained;
        this.durationMs = builder.durationMs;
        this.successful = builder.successful;
        this.errorMessage = builder.errorMessage;
    }

    public CompactionTask getTask() {
        return task;
    }

    public List<LogSegment> getOutputSegments() {
        return outputSegments;
    }

    public long getBytesRead() {
        return bytesRead;
    }

    public long getBytesWritten() {
        return bytesWritten;
    }

    public long getRecordsProcessed() {
        return recordsProcessed;
    }

    public long getRecordsRetained() {
        return recordsRetained;
    }

    public long getDurationMs() {
        return durationMs;
    }

    public boolean isSuccessful() {
        return successful;
    }

    public String getErrorMessage() {
        return errorMessage;
    }

    /**
     * Calculate the write amplification factor.
     *
     * @return bytes written / bytes read
     */
    public double getWriteAmplification() {
        return bytesRead > 0 ? (double) bytesWritten / bytesRead : 0.0;
    }

    /**
     * Calculate the space savings ratio.
     *
     * @return (bytes read - bytes written) / bytes read
     */
    public double getSpaceSavings() {
        return bytesRead > 0 ? (double) (bytesRead - bytesWritten) / bytesRead : 0.0;
    }

    @Override
    public String toString() {
        return "CompactionResult{" +
            "successful=" + successful +
            ", bytesRead=" + bytesRead +
            ", bytesWritten=" + bytesWritten +
            ", recordsProcessed=" + recordsProcessed +
            ", recordsRetained=" + recordsRetained +
            ", durationMs=" + durationMs +
            ", writeAmp=" + String.format("%.2f", getWriteAmplification()) +
            ", spaceSavings=" + String.format("%.2f%%", getSpaceSavings() * 100) +
            (errorMessage != null ? ", error=" + errorMessage : "") +
            '}';
    }

    public static Builder builder(CompactionTask task) {
        return new Builder(task);
    }

    public static class Builder {
        private final CompactionTask task;
        private List<LogSegment> outputSegments;
        private long bytesRead = 0;
        private long bytesWritten = 0;
        private long recordsProcessed = 0;
        private long recordsRetained = 0;
        private long durationMs = 0;
        private boolean successful = true;
        private String errorMessage = null;

        public Builder(CompactionTask task) {
            this.task = task;
        }

        public Builder outputSegments(List<LogSegment> outputSegments) {
            this.outputSegments = outputSegments;
            return this;
        }

        public Builder bytesRead(long bytesRead) {
            this.bytesRead = bytesRead;
            return this;
        }

        public Builder bytesWritten(long bytesWritten) {
            this.bytesWritten = bytesWritten;
            return this;
        }

        public Builder recordsProcessed(long recordsProcessed) {
            this.recordsProcessed = recordsProcessed;
            return this;
        }

        public Builder recordsRetained(long recordsRetained) {
            this.recordsRetained = recordsRetained;
            return this;
        }

        public Builder durationMs(long durationMs) {
            this.durationMs = durationMs;
            return this;
        }

        public Builder successful(boolean successful) {
            this.successful = successful;
            return this;
        }

        public Builder errorMessage(String errorMessage) {
            this.errorMessage = errorMessage;
            this.successful = false;
            return this;
        }

        public CompactionResult build() {
            return new CompactionResult(this);
        }
    }
}
