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
 * Result of a consensus operation.
 */
public class ConsensusResult {
    private final boolean accepted;
    private final Proposal proposal;
    private final HybridTimestamp commitTimestamp;
    private final String reason;

    private ConsensusResult(boolean accepted, Proposal proposal, HybridTimestamp commitTimestamp, String reason) {
        this.accepted = accepted;
        this.proposal = proposal;
        this.commitTimestamp = commitTimestamp;
        this.reason = reason;
    }

    public static ConsensusResult success(Proposal proposal, HybridTimestamp commitTimestamp) {
        return new ConsensusResult(true, proposal, commitTimestamp, null);
    }

    public static ConsensusResult failure(String reason) {
        return new ConsensusResult(false, null, null, reason);
    }

    public boolean isAccepted() {
        return accepted;
    }

    public Proposal getProposal() {
        return proposal;
    }

    public HybridTimestamp getCommitTimestamp() {
        return commitTimestamp;
    }

    public String getReason() {
        return reason;
    }
}
