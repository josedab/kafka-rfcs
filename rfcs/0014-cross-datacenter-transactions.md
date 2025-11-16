# RFC-0014: Cross-Datacenter Transactions

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Introduce global exactly-once semantics with cross-datacenter transactions using a hybrid consensus protocol, enabling ACID transactions spanning multiple regions with sub-100ms commit latency. This achieves true global consistency while maintaining 99.99% availability even during region failures.

## Motivation

### Current Problems

```java
// Current: No cross-DC transaction support
// Transaction in DC1
producer1.beginTransaction();
producer1.send(record1);
producer1.commitTransaction();

// Separate transaction in DC2 - not atomic!
producer2.beginTransaction();
producer2.send(record2);
producer2.commitTransaction();
// If DC2 fails, inconsistent state!
```

**Critical Issues:**
1. **No Global Atomicity**: Transactions limited to single DC
2. **Inconsistent State**: Partial failures cause divergence
3. **Complex Coordination**: Manual 2PC implementation
4. **High Latency**: Cross-DC coordination is slow
5. **Split-Brain Risk**: Network partitions cause inconsistency

### Expected Benefits

1. **Global Exactly-Once**: ACID across all datacenters
2. **Sub-100ms Commits**: Fast global consensus
3. **Automatic Failover**: Transactions survive DC failures
4. **Strong Consistency**: Linearizable global ordering
5. **99.99% Availability**: Resilient to region outages

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│              Global Transaction Coordinator              │
│                  (Multi-Region Paxos)                    │
└────────────┬───────────────┬───────────────┬────────────┘
             │               │               │
    ┌────────▼──────┐ ┌─────▼──────┐ ┌─────▼──────┐
    │   US-East     │ │  EU-West   │ │ Asia-Pacific│
    │   Region      │ │   Region   │ │   Region    │
    │ ┌──────────┐  │ │┌──────────┐│ │┌──────────┐ │
    │ │  Local   │  │ ││  Local   ││ ││  Local   │ │
    │ │   TXN    │  │ ││   TXN    ││ ││   TXN    │ │
    │ │Coordinator│ │ ││Coordinator││ ││Coordinator││
    │ └──────────┘  │ │└──────────┘│ │└──────────┘ │
    │ ┌──────────┐  │ │┌──────────┐│ │┌──────────┐ │
    │ │ Regional │  │ ││ Regional ││ ││ Regional │ │
    │ │  Brokers │  │ ││  Brokers ││ ││  Brokers │ │
    │ └──────────┘  │ │└──────────┘│ │└──────────┘ │
    └───────────────┘ └────────────┘ └────────────┘
```

### Core Components

#### 1. Global Transaction Coordinator

```java
public class GlobalTransactionCoordinator {
    private final MultiPaxosConsensus consensus;
    private final Map<TransactionalId, GlobalTransaction> transactions;
    private final RegionManager regionManager;
    private final ClockService clockService;
    
    public GlobalTransactionResult beginTransaction(
            TransactionalId transactionalId,
            Set<Region> participatingRegions) {
        
        // Generate global transaction ID with hybrid logical clock
        GlobalTransactionId gtxId = new GlobalTransactionId(
            transactionalId,
            clockService.getHybridTimestamp(),
            UUID.randomUUID()
        );
        
        // Create transaction state
        GlobalTransaction gtx = new GlobalTransaction(
            gtxId,
            participatingRegions,
            TransactionState.PREPARING
        );
        
        // Achieve consensus on transaction start
        ConsensusResult result = consensus.propose(
            new BeginTransactionProposal(gtx)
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
            new CommitTransactionProposal(gtxId, prepareResult.getWriteSet())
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
        }
    }
}
```

#### 2. Hybrid Logical Clock

```java
public class HybridLogicalClock {
    private final AtomicLong physicalTime;
    private final AtomicLong logicalTime;
    private final int nodeId;
    
    public HybridTimestamp now() {
        long physical = System.currentTimeMillis();
        long logical = 0;
        
        while (true) {
            long currentPhysical = physicalTime.get();
            long currentLogical = logicalTime.get();
            
            if (physical > currentPhysical) {
                // Physical time advanced, reset logical
                if (physicalTime.compareAndSet(currentPhysical, physical)) {
                    logicalTime.set(0);
                    return new HybridTimestamp(physical, 0, nodeId);
                }
            } else {
                // Same physical time, increment logical
                physical = currentPhysical;
                logical = currentLogical + 1;
                
                if (logicalTime.compareAndSet(currentLogical, logical)) {
                    return new HybridTimestamp(physical, logical, nodeId);
                }
            }
        }
    }
    
    public HybridTimestamp update(HybridTimestamp remote) {
        while (true) {
            HybridTimestamp local = now();
            
            if (local.compareTo(remote) >= 0) {
                return local;
            }
            
            // Update to remote + 1
            long newPhysical = Math.max(local.physical, remote.physical);
            long newLogical = (newPhysical == remote.physical) ? 
                remote.logical + 1 : 0;
            
            if (physicalTime.compareAndSet(local.physical, newPhysical) &&
                logicalTime.compareAndSet(local.logical, newLogical)) {
                return new HybridTimestamp(newPhysical, newLogical, nodeId);
            }
        }
    }
    
    public static class HybridTimestamp implements Comparable<HybridTimestamp> {
        private final long physical;
        private final long logical;
        private final int nodeId;
        
        @Override
        public int compareTo(HybridTimestamp other) {
            int physicalCmp = Long.compare(physical, other.physical);
            if (physicalCmp != 0) return physicalCmp;
            
            int logicalCmp = Long.compare(logical, other.logical);
            if (logicalCmp != 0) return logicalCmp;
            
            return Integer.compare(nodeId, other.nodeId);
        }
        
        public byte[] toBytes() {
            ByteBuffer buffer = ByteBuffer.allocate(20);
            buffer.putLong(physical);
            buffer.putLong(logical);
            buffer.putInt(nodeId);
            return buffer.array();
        }
    }
}
```

#### 3. Multi-Region Consensus

```java
public class MultiRegionPaxos {
    private final Map<Region, PaxosAcceptor> acceptors;
    private final PaxosProposer proposer;
    private final int quorumSize;
    
    public ConsensusResult propose(Proposal proposal) {
        // Phase 1: Prepare
        long proposalNumber = generateProposalNumber();
        PrepareRequest prepareReq = new PrepareRequest(proposalNumber, proposal);
        
        List<PrepareResponse> prepareResponses = sendPrepare(prepareReq);
        
        if (prepareResponses.size() < quorumSize) {
            return ConsensusResult.failure("Insufficient prepare responses");
        }
        
        // Find highest accepted proposal
        Proposal highestAccepted = findHighestAccepted(prepareResponses);
        Proposal toPropose = (highestAccepted != null) ? highestAccepted : proposal;
        
        // Phase 2: Accept
        AcceptRequest acceptReq = new AcceptRequest(proposalNumber, toPropose);
        List<AcceptResponse> acceptResponses = sendAccept(acceptReq);
        
        if (acceptResponses.size() >= quorumSize) {
            // Consensus achieved
            return ConsensusResult.success(toPropose, generateCommitTimestamp());
        } else {
            return ConsensusResult.failure("Insufficient accept responses");
        }
    }
    
    private List<PrepareResponse> sendPrepare(PrepareRequest request) {
        List<CompletableFuture<PrepareResponse>> futures = new ArrayList<>();
        
        for (PaxosAcceptor acceptor : acceptors.values()) {
            futures.add(CompletableFuture.supplyAsync(() -> 
                acceptor.prepare(request)
            ).orTimeout(PREPARE_TIMEOUT_MS, TimeUnit.MILLISECONDS));
        }
        
        // Wait for quorum
        return collectQuorum(futures, quorumSize);
    }
    
    // Optimized Multi-Paxos for consecutive proposals
    public class MultiPaxosOptimizer {
        private Long currentLeader;
        private long leaderLeaseExpiry;
        
        public ConsensusResult optimizedPropose(Proposal proposal) {
            if (isLeader() && !leaderLeaseExpired()) {
                // Skip prepare phase as leader
                return fastPathAccept(proposal);
            } else {
                // Full Paxos round
                return propose(proposal);
            }
        }
        
        private ConsensusResult fastPathAccept(Proposal proposal) {
            // Direct to accept phase with leader lease
            AcceptRequest acceptReq = new AcceptRequest(
                currentLeaderProposalNumber(),
                proposal
            );
            
            List<AcceptResponse> responses = sendAccept(acceptReq);
            
            if (responses.size() >= quorumSize) {
                // Renew leader lease
                renewLeaderLease();
                return ConsensusResult.success(proposal, generateCommitTimestamp());
            } else {
                // Lost leadership
                currentLeader = null;
                return propose(proposal); // Fallback to full Paxos
            }
        }
    }
}
```

#### 4. Regional Transaction Coordinator

```java
public class RegionalTransactionCoordinator {
    private final Region region;
    private final Map<GlobalTransactionId, RegionalTransaction> transactions;
    private final ConflictDetector conflictDetector;
    private final WriteAheadLog wal;
    
    public RegionPrepareResult prepare(GlobalTransactionId gtxId) {
        RegionalTransaction rtx = transactions.get(gtxId);
        
        if (rtx == null) {
            return RegionPrepareResult.failure("Transaction not found");
        }
        
        // Check for conflicts
        Set<Conflict> conflicts = conflictDetector.detectConflicts(rtx);
        
        if (!conflicts.isEmpty()) {
            return RegionPrepareResult.failure("Conflicts detected", conflicts);
        }
        
        // Prepare transaction (acquire locks, validate)
        try {
            // Acquire write locks
            for (Write write : rtx.getWriteSet()) {
                if (!acquireLock(write.getKey(), gtxId, LockType.WRITE)) {
                    return RegionPrepareResult.failure("Failed to acquire lock");
                }
            }
            
            // Validate read set
            for (Read read : rtx.getReadSet()) {
                if (!validate(read)) {
                    return RegionPrepareResult.failure("Read validation failed");
                }
            }
            
            // Write prepare record to WAL
            wal.append(new PrepareRecord(gtxId, rtx.getWriteSet()));
            
            // Mark as prepared
            rtx.setState(TransactionState.PREPARED);
            
            return RegionPrepareResult.success(rtx.getWriteSet());
            
        } catch (Exception e) {
            // Rollback on any error
            rollbackPrepare(rtx);
            return RegionPrepareResult.failure(e.getMessage());
        }
    }
    
    public void commit(GlobalTransactionId gtxId, HybridTimestamp commitTimestamp) {
        RegionalTransaction rtx = transactions.get(gtxId);
        
        // Apply writes with commit timestamp
        for (Write write : rtx.getWriteSet()) {
            applyWrite(write, commitTimestamp);
        }
        
        // Write commit record
        wal.append(new CommitRecord(gtxId, commitTimestamp));
        
        // Release locks
        releaseLocks(rtx);
        
        // Notify subscribers
        notifyCommit(rtx, commitTimestamp);
        
        // Clean up
        transactions.remove(gtxId);
    }
    
    // Optimistic concurrency control with MVCC
    private boolean validate(Read read) {
        Version latestVersion = getLatestVersion(read.getKey());
        
        // Check if read version is still current
        return latestVersion.getTimestamp().equals(read.getReadTimestamp());
    }
}
```

#### 5. Conflict Resolution

```java
public class ConflictDetector {
    private final DependencyGraph dependencyGraph;
    private final SerializationGraph serializationGraph;
    
    public Set<Conflict> detectConflicts(RegionalTransaction rtx) {
        Set<Conflict> conflicts = new HashSet<>();
        
        // Check write-write conflicts
        for (Write write : rtx.getWriteSet()) {
            List<GlobalTransactionId> concurrent = findConcurrentWrites(write.getKey());
            
            for (GlobalTransactionId concurrentTx : concurrent) {
                if (!canSerialize(rtx.getId(), concurrentTx)) {
                    conflicts.add(new WriteWriteConflict(
                        rtx.getId(),
                        concurrentTx,
                        write.getKey()
                    ));
                }
            }
        }
        
        // Check read-write conflicts (for strict serializability)
        for (Read read : rtx.getReadSet()) {
            List<GlobalTransactionId> writers = findConcurrentWriters(
                read.getKey(),
                read.getReadTimestamp()
            );
            
            for (GlobalTransactionId writer : writers) {
                if (createsCycle(rtx.getId(), writer)) {
                    conflicts.add(new ReadWriteConflict(
                        rtx.getId(),
                        writer,
                        read.getKey()
                    ));
                }
            }
        }
        
        return conflicts;
    }
    
    // Automatic conflict resolution strategies
    public class ConflictResolver {
        public ResolutionStrategy selectStrategy(Conflict conflict) {
            if (conflict instanceof WriteWriteConflict) {
                // Last-writer-wins for non-critical data
                if (!isCriticalData(conflict.getKey())) {
                    return new LastWriterWinsStrategy();
                }
                // First-writer-wins for critical data
                return new FirstWriterWinsStrategy();
            } else if (conflict instanceof ReadWriteConflict) {
                // Retry with newer snapshot
                return new SnapshotRefreshStrategy();
            }
            
            return new AbortStrategy();
        }
    }
    
    // Deterministic conflict resolution across regions
    public class DeterministicResolver {
        public GlobalTransactionId selectWinner(
                Set<GlobalTransactionId> conflicting) {
            
            // Use hybrid timestamp for deterministic ordering
            return conflicting.stream()
                .min(Comparator.comparing(GlobalTransactionId::getTimestamp))
                .orElseThrow();
        }
    }
}
```

#### 6. Geo-Distributed Replication

```java
public class GeoReplicator {
    private final Map<Region, ReplicationChannel> channels;
    private final AdaptiveReplicationController controller;
    
    public void replicateTransaction(GlobalTransaction gtx, 
                                    HybridTimestamp commitTs) {
        // Determine replication strategy based on transaction type
        ReplicationStrategy strategy = selectStrategy(gtx);
        
        switch (strategy) {
            case SYNCHRONOUS:
                replicateSynchronously(gtx, commitTs);
                break;
                
            case ASYNCHRONOUS:
                replicateAsynchronously(gtx, commitTs);
                break;
                
            case SEMI_SYNCHRONOUS:
                replicateSemiSynchronously(gtx, commitTs);
                break;
        }
    }
    
    private void replicateSynchronously(GlobalTransaction gtx,
                                       HybridTimestamp commitTs) {
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        
        for (Region region : gtx.getParticipatingRegions()) {
            ReplicationChannel channel = channels.get(region);
            futures.add(channel.replicate(gtx, commitTs));
        }
        
        // Wait for all regions
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .get(REPLICATION_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }
    
    // Adaptive replication with dynamic quorum
    public class AdaptiveReplicationController {
        private final LatencyMonitor latencyMonitor;
        private final AvailabilityMonitor availabilityMonitor;
        
        public int calculateQuorumSize(Set<Region> regions) {
            // Adjust quorum based on network conditions
            Map<Region, Double> latencies = latencyMonitor.getCurrentLatencies();
            Map<Region, Double> availabilities = availabilityMonitor.getAvailabilities();
            
            // Calculate effective quorum
            int minQuorum = (regions.size() / 2) + 1;
            int targetQuorum = minQuorum;
            
            // Increase quorum if latencies are stable
            if (isLatencyStable(latencies)) {
                targetQuorum = Math.min(regions.size() - 1, minQuorum + 1);
            }
            
            // Decrease quorum if availability is low
            if (hasLowAvailability(availabilities)) {
                targetQuorum = minQuorum;
            }
            
            return targetQuorum;
        }
    }
}
```

#### 7. Failure Handling

```java
public class CrossDCFailureHandler {
    private final FailureDetector failureDetector;
    private final RecoveryManager recoveryManager;
    private final LeaderElection leaderElection;
    
    public void handleRegionFailure(Region failedRegion) {
        // Detect failure type
        FailureType type = failureDetector.detectFailureType(failedRegion);
        
        switch (type) {
            case NETWORK_PARTITION:
                handleNetworkPartition(failedRegion);
                break;
                
            case COMPLETE_FAILURE:
                handleCompleteFailure(failedRegion);
                break;
                
            case PARTIAL_FAILURE:
                handlePartialFailure(failedRegion);
                break;
        }
    }
    
    private void handleNetworkPartition(Region partitionedRegion) {
        // Check if we have quorum
        Set<Region> availableRegions = getAvailableRegions();
        
        if (hasQuorum(availableRegions)) {
            // Continue with available regions
            updateQuorumConfiguration(availableRegions);
            
            // Mark partitioned transactions as uncertain
            markUncertainTransactions(partitionedRegion);
            
            // Start reconciliation protocol
            startReconciliation(partitionedRegion);
        } else {
            // Lost quorum, enter read-only mode
            enterReadOnlyMode();
            
            // Wait for partition heal
            waitForPartitionHeal();
        }
    }
    
    // Reconciliation after partition heal
    public class PartitionReconciler {
        public void reconcile(Region healedRegion) {
            // Get divergent transactions
            Set<GlobalTransactionId> divergent = findDivergentTransactions(healedRegion);
            
            for (GlobalTransactionId gtxId : divergent) {
                GlobalTransaction localTx = getLocalTransaction(gtxId);
                GlobalTransaction remoteTx = getRemoteTransaction(healedRegion, gtxId);
                
                if (localTx != null && remoteTx != null) {
                    // Both sides have the transaction
                    if (!localTx.equals(remoteTx)) {
                        // Conflict - use deterministic resolution
                        GlobalTransaction winner = resolveConflict(localTx, remoteTx);
                        applyResolution(winner);
                    }
                } else if (localTx != null) {
                    // Only local has it - replicate to healed region
                    replicateToRegion(localTx, healedRegion);
                } else if (remoteTx != null) {
                    // Only remote has it - apply locally
                    applyRemoteTransaction(remoteTx);
                }
            }
        }
    }
}
```

#### 8. Client API

```java
// Cross-datacenter transaction API
public class GlobalKafkaProducer extends KafkaProducer<K, V> {
    private final GlobalTransactionManager txManager;
    private GlobalTransactionContext currentTx;
    
    public void beginGlobalTransaction(Set<String> regions) {
        if (currentTx != null) {
            throw new IllegalStateException("Transaction already in progress");
        }
        
        // Convert region names to Region objects
        Set<Region> regionSet = regions.stream()
            .map(Region::fromName)
            .collect(Collectors.toSet());
        
        // Begin global transaction
        GlobalTransactionId gtxId = txManager.beginTransaction(
            transactionalId,
            regionSet
        );
        
        currentTx = new GlobalTransactionContext(gtxId, regionSet);
    }
    
    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record) {
        if (currentTx == null) {
            // Non-transactional send
            return super.send(record);
        }
        
        // Determine target region
        Region targetRegion = routingPolicy.selectRegion(record);
        
        // Add to transaction
        currentTx.addWrite(targetRegion, record);
        
        // Send with transaction context
        ProducerRecord<K, V> txRecord = new ProducerRecord<>(
            record.topic(),
            record.partition(),
            record.timestamp(),
            record.key(),
            record.value(),
            addTransactionHeaders(record.headers(), currentTx)
        );
        
        return super.send(txRecord);
    }
    
    public void commitGlobalTransaction() {
        if (currentTx == null) {
            throw new IllegalStateException("No transaction in progress");
        }
        
        try {
            // Commit globally
            CommitResult result = txManager.commitTransaction(currentTx.getId());
            
            if (!result.isSuccess()) {
                throw new TransactionAbortedException(result.getReason());
            }
            
            // Update local state with commit timestamp
            updateCommitTimestamp(result.getCommitTimestamp());
            
        } finally {
            currentTx = null;
        }
    }
    
    public void abortGlobalTransaction() {
        if (currentTx == null) {
            throw new IllegalStateException("No transaction in progress");
        }
        
        try {
            txManager.abortTransaction(currentTx.getId());
        } finally {
            currentTx = null;
        }
    }
}
```

### Configuration

```yaml
# cross-dc-config.yaml
globalTransactions:
  enabled: true
  
  regions:
    - name: us-east
      endpoints: ["kafka1.us-east:9092", "kafka2.us-east:9092"]
      weight: 0.4
      
    - name: eu-west
      endpoints: ["kafka1.eu-west:9092", "kafka2.eu-west:9092"]
      weight: 0.3
      
    - name: asia-pacific
      endpoints: ["kafka1.asia:9092", "kafka2.asia:9092"]
      weight: 0.3
  
  consensus:
    protocol: multi-paxos  # multi-paxos | raft | epaxos
    quorumSize: 2  # Minimum 2 out of 3 regions
    leaderLeaseDuration: 10s
    
  timing:
    prepareTimeout: 5s
    commitTimeout: 10s
    maxClockSkew: 500ms
    
  conflictResolution:
    strategy: timestamp  # timestamp | priority | custom
    
  replication:
    mode: semi-synchronous  # synchronous | asynchronous | semi-synchronous
    quorumWrites: 2
    
  failover:
    detectionTimeout: 30s
    recoveryMode: automatic
```

## Drawbacks

1. **Latency Overhead**: Cross-DC coordination adds latency
2. **Complexity**: Distributed consensus is complex
3. **Network Costs**: Inter-DC traffic is expensive
4. **CAP Tradeoffs**: Must choose between consistency and availability
5. **Clock Synchronization**: Requires time synchronization

## Alternatives

### Alternative 1: Eventual Consistency
Use conflict-free replicated data types (CRDTs)
- **Pros**: No coordination needed
- **Cons**: No strong consistency guarantees

### Alternative 2: Regional Transactions Only
Limit transactions to single region
- **Pros**: Simple, fast
- **Cons**: No global consistency

### Alternative 3: External Coordinator
Use Spanner-like external system
- **Pros**: Proven solution
- **Cons**: Additional dependency, vendor lock-in

## Unresolved Questions

1. **Clock Skew**: How much clock skew is acceptable?
2. **Quorum Size**: Fixed vs. dynamic quorum?
3. **Conflict Resolution**: Automatic vs. application-defined?
4. **Partial Failures**: How to handle partial region failures?
5. **Migration Path**: How to migrate existing applications?

## Implementation Guidance

### Development Phases

#### Phase 1: Basic Protocol (3 months)
1. Hybrid logical clocks
2. Basic 2PC implementation
3. Single leader consensus

#### Phase 2: Optimizations (2 months)
1. Multi-Paxos optimization
2. Batching and pipelining
3. Adaptive quorum

#### Phase 3: Production Features (2 months)
1. Failure handling
2. Monitoring and debugging
3. Client libraries

## References

- [Spanner: Google's Globally-Distributed Database](https://research.google/pubs/pub39966/)
- [Calvin: Fast Distributed Transactions](http://cs.yale.edu/homes/thomson/publications/calvin-sigmod12.pdf)
- [CockroachDB Multi-Region](https://www.cockroachlabs.com/docs/stable/multiregion-overview.html)
- [FaunaDB ACID Transactions](https://fauna.com/blog/acid-transactions-in-a-globally-distributed-database)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 8.0 (experimental), Kafka 9.0 (GA)