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

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * Multi-region Paxos consensus implementation for global transactions.
 */
public class MultiRegionPaxos {
    private static final long PREPARE_TIMEOUT_MS = 5000;
    private static final long ACCEPT_TIMEOUT_MS = 5000;

    private final Map<Region, PaxosAcceptor> acceptors;
    private final int quorumSize;
    private final HybridLogicalClock clock;
    private final AtomicLong proposalCounter;

    public MultiRegionPaxos(Map<Region, PaxosAcceptor> acceptors, int quorumSize, HybridLogicalClock clock) {
        this.acceptors = acceptors;
        this.quorumSize = quorumSize;
        this.clock = clock;
        this.proposalCounter = new AtomicLong(0);
    }

    /**
     * Propose a value using Paxos consensus.
     * @param proposal The proposal to achieve consensus on
     * @return The consensus result
     */
    public ConsensusResult propose(Proposal proposal) {
        // Phase 1: Prepare
        long proposalNumber = generateProposalNumber();
        PrepareRequest prepareReq = new PrepareRequest(proposalNumber, proposal);

        List<PrepareResponse> prepareResponses = sendPrepare(prepareReq);

        if (prepareResponses.size() < quorumSize) {
            return ConsensusResult.failure("Insufficient prepare responses: " + prepareResponses.size() + " < " + quorumSize);
        }

        // Find highest accepted proposal
        Proposal highestAccepted = findHighestAccepted(prepareResponses);
        Proposal toPropose = (highestAccepted != null) ? highestAccepted : proposal;

        // Phase 2: Accept
        AcceptRequest acceptReq = new AcceptRequest(proposalNumber, toPropose);
        List<AcceptResponse> acceptResponses = sendAccept(acceptReq);

        if (acceptResponses.size() >= quorumSize) {
            // Consensus achieved
            return ConsensusResult.success(toPropose, clock.now());
        } else {
            return ConsensusResult.failure("Insufficient accept responses: " + acceptResponses.size() + " < " + quorumSize);
        }
    }

    private long generateProposalNumber() {
        return proposalCounter.incrementAndGet();
    }

    private List<PrepareResponse> sendPrepare(PrepareRequest request) {
        List<CompletableFuture<PrepareResponse>> futures = new ArrayList<>();

        for (PaxosAcceptor acceptor : acceptors.values()) {
            futures.add(
                CompletableFuture.supplyAsync(() -> acceptor.prepare(request))
                    .orTimeout(PREPARE_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .exceptionally(ex -> null)
            );
        }

        // Wait for quorum
        return collectQuorum(futures, quorumSize);
    }

    private List<AcceptResponse> sendAccept(AcceptRequest request) {
        List<CompletableFuture<AcceptResponse>> futures = new ArrayList<>();

        for (PaxosAcceptor acceptor : acceptors.values()) {
            futures.add(
                CompletableFuture.supplyAsync(() -> acceptor.accept(request))
                    .orTimeout(ACCEPT_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                    .exceptionally(ex -> null)
            );
        }

        // Wait for quorum
        return collectQuorum(futures, quorumSize);
    }

    private <T> List<T> collectQuorum(List<CompletableFuture<T>> futures, int quorum) {
        // Wait for all to complete or timeout
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .exceptionally(ex -> null)
            .join();

        // Collect non-null results
        return futures.stream()
            .map(f -> f.getNow(null))
            .filter(r -> r != null)
            .limit(quorum)
            .collect(Collectors.toList());
    }

    private Proposal findHighestAccepted(List<PrepareResponse> responses) {
        return responses.stream()
            .filter(r -> r.getAcceptedProposal() != null)
            .max((r1, r2) -> Long.compare(r1.getAcceptedProposalNumber(), r2.getAcceptedProposalNumber()))
            .map(PrepareResponse::getAcceptedProposal)
            .orElse(null);
    }

    /**
     * Paxos acceptor for a specific region.
     */
    public static class PaxosAcceptor {
        private long promisedProposalNumber = -1;
        private long acceptedProposalNumber = -1;
        private Proposal acceptedProposal = null;

        public synchronized PrepareResponse prepare(PrepareRequest request) {
            if (request.getProposalNumber() > promisedProposalNumber) {
                promisedProposalNumber = request.getProposalNumber();
                return new PrepareResponse(true, acceptedProposalNumber, acceptedProposal);
            } else {
                return new PrepareResponse(false, -1, null);
            }
        }

        public synchronized AcceptResponse accept(AcceptRequest request) {
            if (request.getProposalNumber() >= promisedProposalNumber) {
                promisedProposalNumber = request.getProposalNumber();
                acceptedProposalNumber = request.getProposalNumber();
                acceptedProposal = request.getProposal();
                return new AcceptResponse(true);
            } else {
                return new AcceptResponse(false);
            }
        }
    }

    /**
     * Prepare phase request.
     */
    public static class PrepareRequest {
        private final long proposalNumber;
        private final Proposal proposal;

        public PrepareRequest(long proposalNumber, Proposal proposal) {
            this.proposalNumber = proposalNumber;
            this.proposal = proposal;
        }

        public long getProposalNumber() {
            return proposalNumber;
        }

        public Proposal getProposal() {
            return proposal;
        }
    }

    /**
     * Prepare phase response.
     */
    public static class PrepareResponse {
        private final boolean promised;
        private final long acceptedProposalNumber;
        private final Proposal acceptedProposal;

        public PrepareResponse(boolean promised, long acceptedProposalNumber, Proposal acceptedProposal) {
            this.promised = promised;
            this.acceptedProposalNumber = acceptedProposalNumber;
            this.acceptedProposal = acceptedProposal;
        }

        public boolean isPromised() {
            return promised;
        }

        public long getAcceptedProposalNumber() {
            return acceptedProposalNumber;
        }

        public Proposal getAcceptedProposal() {
            return acceptedProposal;
        }
    }

    /**
     * Accept phase request.
     */
    public static class AcceptRequest {
        private final long proposalNumber;
        private final Proposal proposal;

        public AcceptRequest(long proposalNumber, Proposal proposal) {
            this.proposalNumber = proposalNumber;
            this.proposal = proposal;
        }

        public long getProposalNumber() {
            return proposalNumber;
        }

        public Proposal getProposal() {
            return proposal;
        }
    }

    /**
     * Accept phase response.
     */
    public static class AcceptResponse {
        private final boolean accepted;

        public AcceptResponse(boolean accepted) {
            this.accepted = accepted;
        }

        public boolean isAccepted() {
            return accepted;
        }
    }
}
