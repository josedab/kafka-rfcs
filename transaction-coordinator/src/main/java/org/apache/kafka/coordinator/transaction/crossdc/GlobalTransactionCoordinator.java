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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/**
 * Global transaction coordinator for cross-datacenter transactions.
 * Coordinates atomic transactions spanning multiple geographic regions using Paxos consensus.
 */
public class GlobalTransactionCoordinator {
    private static final long PREPARE_TIMEOUT_MS = 5000;

    private final MultiRegionPaxos consensus;
    private final Map<String, GlobalTransaction> transactions;
    private final RegionManager regionManager;
    private final HybridLogicalClock clockService;

    public GlobalTransactionCoordinator(
        MultiRegionPaxos consensus,
        RegionManager regionManager,
        HybridLogicalClock clockService
    ) {
        this.consensus = consensus;
        this.regionManager = regionManager;
        this.clockService = clockService;
        this.transactions = new ConcurrentHashMap<>();
    }

    /**
     * Begin a new global transaction.
     *
     * @param transactionalId The transactional ID
     * @param participatingRegions The regions participating in this transaction
     * @return Result containing the global transaction ID or failure reason
     */
    public GlobalTransactionResult beginTransaction(
        String transactionalId,
        Set<Region> participatingRegions
    ) {
        // Generate global transaction ID with hybrid logical clock
        GlobalTransactionId gtxId = new GlobalTransactionId(
            transactionalId,
            clockService.now(),
            UUID.randomUUID()
        );

        // Create transaction state
        GlobalTransaction gtx = new GlobalTransaction(
            gtxId,
            participatingRegions,
            CrossDCTransactionState.PREPARING
        );

        // Achieve consensus on transaction start
        ConsensusResult result = consensus.propose(
            new Proposal.BeginTransactionProposal(gtx)
        );

        if (result.isAccepted()) {
            transactions.put(transactionalId, gtx);

            // Notify regional coordinators
            for (Region region : participatingRegions) {
                regionManager.notifyTransactionBegin(region, gtx);
            }

            return GlobalTransactionResult.success(gtxId);
        } else {
            return GlobalTransactionResult.failure(result.getReason());
        }
    }

    /**
     * Commit a global transaction.
     *
     * @param gtxId The global transaction ID
     * @return Commit result containing timestamp or failure reason
     */
    public CommitResult commitTransaction(GlobalTransactionId gtxId) {
        GlobalTransaction gtx = transactions.get(gtxId.getTransactionalId());

        if (gtx == null) {
            return CommitResult.failure("Transaction not found");
        }

        // Phase 1: Prepare
        PrepareResult prepareResult = runPreparePhase(gtx);

        if (!prepareResult.canCommit()) {
            // Abort if any region cannot commit
            runAbortPhase(gtx);
            return CommitResult.aborted(prepareResult.getReason());
        }

        // Phase 2: Commit with consensus
        ConsensusResult consensusResult = consensus.propose(
            new Proposal.CommitTransactionProposal(gtxId, prepareResult.getWriteSet())
        );

        if (consensusResult.isAccepted()) {
            // Notify all regions to commit
            runCommitPhase(gtx, consensusResult.getCommitTimestamp());
            return CommitResult.success(consensusResult.getCommitTimestamp());
        } else {
            // Consensus failed, abort
            runAbortPhase(gtx);
            return CommitResult.aborted(consensusResult.getReason());
        }
    }

    /**
     * Abort a global transaction.
     *
     * @param gtxId The global transaction ID
     */
    public void abortTransaction(GlobalTransactionId gtxId) {
        GlobalTransaction gtx = transactions.get(gtxId.getTransactionalId());
        if (gtx != null) {
            runAbortPhase(gtx);
        }
    }

    /**
     * Run the prepare phase across all participating regions.
     */
    private PrepareResult runPreparePhase(GlobalTransaction gtx) {
        List<CompletableFuture<RegionPrepareResult>> futures = new ArrayList<>();

        for (Region region : gtx.getParticipatingRegions()) {
            futures.add(CompletableFuture.supplyAsync(() ->
                regionManager.prepare(region, gtx.getId())
            ));
        }

        // Wait for all regions with timeout
        try {
            List<RegionPrepareResult> results = CompletableFuture
                .allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(v -> futures.stream()
                    .map(CompletableFuture::join)
                    .collect(Collectors.toList()))
                .get(PREPARE_TIMEOUT_MS, TimeUnit.MILLISECONDS);

            // Check if all regions can commit
            boolean canCommit = results.stream()
                .allMatch(RegionPrepareResult::canCommit);

            if (canCommit) {
                // Merge write sets from all regions
                WriteSet globalWriteSet = mergeWriteSets(results);
                return PrepareResult.success(globalWriteSet);
            } else {
                String reason = results.stream()
                    .filter(r -> !r.canCommit())
                    .map(RegionPrepareResult::getReason)
                    .findFirst()
                    .orElse("Unknown");
                return PrepareResult.failure(reason);
            }
        } catch (TimeoutException e) {
            return PrepareResult.failure("Prepare phase timeout");
        } catch (Exception e) {
            return PrepareResult.failure("Prepare phase failed: " + e.getMessage());
        }
    }

    /**
     * Run the commit phase across all participating regions.
     */
    private void runCommitPhase(GlobalTransaction gtx, HybridTimestamp commitTimestamp) {
        gtx.setState(CrossDCTransactionState.COMMITTING);

        for (Region region : gtx.getParticipatingRegions()) {
            regionManager.commit(region, gtx.getId(), commitTimestamp);
        }

        gtx.setState(CrossDCTransactionState.COMMITTED);
        transactions.remove(gtx.getId().getTransactionalId());
    }

    /**
     * Run the abort phase across all participating regions.
     */
    private void runAbortPhase(GlobalTransaction gtx) {
        gtx.setState(CrossDCTransactionState.ABORTING);

        for (Region region : gtx.getParticipatingRegions()) {
            regionManager.abort(region, gtx.getId());
        }

        gtx.setState(CrossDCTransactionState.ABORTED);
        transactions.remove(gtx.getId().getTransactionalId());
    }

    /**
     * Merge write sets from multiple regions into a single global write set.
     */
    private WriteSet mergeWriteSets(List<RegionPrepareResult> results) {
        WriteSet merged = new WriteSet();
        for (RegionPrepareResult result : results) {
            if (result.getWriteSet() != null) {
                for (WriteSet.Write write : result.getWriteSet().getWrites()) {
                    merged.addWrite(write);
                }
            }
        }
        return merged;
    }
}
