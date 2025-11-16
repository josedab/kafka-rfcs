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
package org.apache.kafka.coordinator.transaction.crossdc;

import org.apache.kafka.coordinator.transaction.crossdc.HybridLogicalClock.HybridTimestamp;

/**
 * Result of committing a global transaction.
 */
public class CommitResult {
    private final boolean success;
    private final HybridTimestamp commitTimestamp;
    private final String reason;

    private CommitResult(boolean success, HybridTimestamp commitTimestamp, String reason) {
        this.success = success;
        this.commitTimestamp = commitTimestamp;
        this.reason = reason;
    }

    public static CommitResult success(HybridTimestamp commitTimestamp) {
        return new CommitResult(true, commitTimestamp, null);
    }

    public static CommitResult failure(String reason) {
        return new CommitResult(false, null, reason);
    }

    public static CommitResult aborted(String reason) {
        return new CommitResult(false, null, reason);
    }

    public boolean isSuccess() {
        return success;
    }

    public HybridTimestamp getCommitTimestamp() {
        return commitTimestamp;
    }

    public String getReason() {
        return reason;
    }
}
