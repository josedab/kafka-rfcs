# RFC-0002: Disaggregated Storage Architecture

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Transform Kafka from tightly-coupled compute and storage to a fully disaggregated architecture where brokers become stateless compute nodes and data resides primarily in object storage (S3/GCS/Azure). This enables 10-second broker scaling, 80% cost reduction, and infinite retention without broker disk constraints.

## Motivation

### Current Architecture Problems

```java
// From UnifiedLog.java:95 - Local storage is mandatory
public class UnifiedLog implements AutoCloseable {
    // LocalLog is required, contains actual log segments
    private final LocalLog localLog;
    
    // Remote storage is optional archival layer
    private volatile long highestOffsetInRemoteStorage = -1L;
}
```

**Critical Issues:**
1. **Scaling Time**: Adding brokers requires 24+ hours to replicate terabytes of data
2. **Cost Inefficiency**: SSD storage costs $0.15/GB/month vs. S3 at $0.023/GB/month (6.5x more expensive)
3. **Retention Limits**: Bounded by broker disk capacity
4. **Operational Complexity**: Storage and compute scaling coupled
5. **Recovery Time**: Broker failures require full data re-replication

### Industry Trends

- **AWS Aurora**: Separated compute/storage, 10x cost reduction
- **Snowflake**: Stateless compute nodes, infinite S3 storage
- **Apache Pulsar**: BookKeeper for disaggregated storage
- **Confluent Kora**: Proprietary disaggregated engine

### Expected Benefits

1. **Instant Scaling**: Add/remove brokers in 10 seconds
2. **Cost Reduction**: 80% lower storage costs
3. **Infinite Retention**: No broker disk limits
4. **Simplified Operations**: Stateless brokers are cattle, not pets
5. **Better Availability**: Broker failures don't lose data

## Detailed Design

### High-Level Architecture

```
┌────────────────────────────────────────────────────────────┐
│                    Client Applications                      │
│         (Producers, Consumers, Admin Clients)              │
└──────────────────────────┬─────────────────────────────────┘
                           │
┌──────────────────────────┴─────────────────────────────────┐
│                    Compute Layer                            │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐       │
│  │  Broker 1   │  │  Broker 2   │  │  Broker N   │       │
│  │ (Stateless) │  │ (Stateless) │  │ (Stateless) │       │
│  └──────┬──────┘  └──────┬──────┘  └──────┬──────┘       │
└─────────┼─────────────────┼─────────────────┼──────────────┘
          │                 │                 │
┌─────────┴─────────────────┴─────────────────┴──────────────┐
│                    Caching Layer                            │
│         Local SSD Cache (Recent Segments Only)             │
└──────────────────────────┬─────────────────────────────────┘
                           │
┌──────────────────────────┴─────────────────────────────────┐
│                   Storage Layer                             │
│      Object Storage (S3/GCS/Azure Blob Storage)            │
│  ┌──────────────────────────────────────────────────┐     │
│  │ /<bucket>/topics/<topic>/<partition>/            │     │
│  │   ├── segment-00000000000000000000.log          │     │
│  │   ├── segment-00000000000000000000.index        │     │
│  │   ├── segment-00000000000000000000.timeindex    │     │
│  │   └── manifest.json                             │     │
│  └──────────────────────────────────────────────────┘     │
└────────────────────────────────────────────────────────────┘
                           │
┌──────────────────────────┴─────────────────────────────────┐
│                   Metadata Layer                            │
│              KRaft Consensus (Segment Mapping)              │
└────────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. DisaggregatedLog Implementation

```java
public class DisaggregatedLog implements UnifiedLog {
    private final RemoteStorageManager remoteStorage;
    private final LocalCache localCache;
    private final SegmentMetadata metadata;
    
    @Override
    public void append(Records records) {
        // Write to current mutable segment in cache
        LogSegment activeSegment = localCache.getOrCreateActiveSegment();
        activeSegment.append(records);
        
        // Async upload when segment is full
        if (activeSegment.isFull()) {
            CompletableFuture<Void> uploadFuture = 
                remoteStorage.uploadSegmentAsync(activeSegment);
            
            // Roll to new segment immediately (don't wait for upload)
            localCache.rollSegment();
            
            // Update metadata after successful upload
            uploadFuture.thenAccept(v -> 
                metadata.markSegmentUploaded(activeSegment.baseOffset()));
        }
    }
    
    @Override
    public Records read(long startOffset, int maxBytes) {
        // Check local cache first
        if (localCache.contains(startOffset)) {
            return localCache.read(startOffset, maxBytes);
        }
        
        // Fetch from remote storage with prefetching
        SegmentLocation location = metadata.findSegment(startOffset);
        CompletableFuture<Records> future = 
            remoteStorage.fetchSegmentAsync(location);
        
        // Prefetch next segments for sequential reads
        prefetchAdjacentSegments(location);
        
        // Cache fetched segment
        return future.thenApply(records -> {
            localCache.put(location, records);
            return records;
        }).join();
    }
}
```

#### 2. Streaming Remote Storage Manager

```java
public class StreamingRemoteStorageManager {
    private final ObjectStorageClient client;
    private final CompressionCodec codec;
    private final ExecutorService uploadExecutor;
    
    public CompletableFuture<Void> uploadSegmentAsync(LogSegment segment) {
        return CompletableFuture.runAsync(() -> {
            // Compress segment data
            byte[] compressed = codec.compress(segment.readAll());
            
            // Generate object key
            String key = generateObjectKey(segment);
            
            // Multi-part upload for large segments
            if (compressed.length > MULTIPART_THRESHOLD) {
                uploadMultipart(key, compressed);
            } else {
                uploadDirect(key, compressed);
            }
            
            // Upload indexes
            uploadIndex(generateIndexKey(segment), segment.offsetIndex());
            uploadIndex(generateTimeIndexKey(segment), segment.timeIndex());
            
            // Update manifest
            updateManifest(segment);
        }, uploadExecutor);
    }
    
    public CompletableFuture<Records> fetchSegmentAsync(SegmentLocation location) {
        return CompletableFuture.supplyAsync(() -> {
            // Parallel fetch of data and indexes
            CompletableFuture<byte[]> dataFuture = 
                client.getObjectAsync(location.dataKey);
            CompletableFuture<byte[]> indexFuture = 
                client.getObjectAsync(location.indexKey);
            
            // Wait for both
            byte[] data = dataFuture.join();
            byte[] index = indexFuture.join();
            
            // Decompress and reconstruct
            byte[] decompressed = codec.decompress(data);
            return new FileRecords(decompressed, index);
        });
    }
}
```

#### 3. Intelligent Local Cache

```java
public class IntelligentLocalCache {
    private final long maxCacheSize;
    private final CacheEvictionPolicy evictionPolicy;
    private final Map<SegmentId, CachedSegment> segments;
    private final BloomFilter<Long> offsetFilter;
    
    public Records read(long startOffset, int maxBytes) {
        SegmentId segmentId = findSegmentId(startOffset);
        CachedSegment segment = segments.get(segmentId);
        
        if (segment != null) {
            // Update access time for LRU
            segment.recordAccess();
            return segment.read(startOffset, maxBytes);
        }
        
        return null; // Cache miss
    }
    
    public void put(SegmentLocation location, Records records) {
        // Check if eviction needed
        while (getCurrentSize() + records.sizeInBytes() > maxCacheSize) {
            evictSegment();
        }
        
        // Add to cache
        CachedSegment segment = new CachedSegment(location, records);
        segments.put(location.segmentId, segment);
        
        // Update bloom filter for quick existence checks
        updateBloomFilter(segment);
    }
    
    private void evictSegment() {
        // Smart eviction based on access patterns
        SegmentId toEvict = evictionPolicy.selectVictim(segments.values());
        segments.remove(toEvict);
    }
}
```

#### 4. Metadata Management

```java
public class DisaggregatedMetadata {
    // Stored in KRaft consensus log
    public static class PartitionManifest {
        private final TopicPartition partition;
        private final List<RemoteSegmentMetadata> segments;
        private final long localRetentionMs;  // How long to keep in cache
        private final long remoteRetentionMs; // How long to keep in S3
        
        public SegmentLocation findSegment(long offset) {
            // Binary search through segment list
            int idx = Collections.binarySearch(segments, offset,
                (segment, targetOffset) -> {
                    if (targetOffset < segment.startOffset) return 1;
                    if (targetOffset > segment.endOffset) return -1;
                    return 0;
                });
            
            return segments.get(idx).location;
        }
    }
    
    public static class RemoteSegmentMetadata {
        private final long startOffset;
        private final long endOffset;
        private final long sizeBytes;
        private final String storageClass; // STANDARD, INFREQUENT_ACCESS, GLACIER
        private final SegmentLocation location;
        private final long uploadTimestamp;
    }
}
```

### Migration Strategy

#### Phase 1: Hybrid Mode (Kafka 5.0)
```properties
# Enable tiered storage with aggressive local deletion
log.segment.delete.delay.ms=60000  # Delete local segments after 1 minute
remote.storage.enable=true
remote.storage.manager.class=DisaggregatedStorageManager
```

#### Phase 2: Cache-Only Mode (Kafka 5.5)
```properties
# Local storage becomes pure cache
storage.mode=cache-only
cache.size.gb=100  # Only recent data cached locally
remote.storage.primary=true
```

#### Phase 3: Full Disaggregation (Kafka 6.0)
```properties
# Stateless brokers
storage.mode=disaggregated
broker.rack.aware.cache=true  # Cache based on rack locality
prefetch.segments=3  # Prefetch adjacent segments
```

### Performance Optimizations

1. **Prefetching**: Predict and fetch next segments
2. **Compression**: Compress before upload (Zstd)
3. **Caching Strategy**: Multi-tier (memory → SSD → remote)
4. **Parallel Operations**: Concurrent uploads/downloads
5. **Rack Awareness**: Cache data close to consumers

### Cost Analysis

**Example: 100TB Cluster**

Current Architecture:
```
Storage: 100TB × RF3 × $0.15/GB = $45,000/month
Compute: 50 × i3.8xlarge = $91,250/month
Total: $136,250/month
```

Disaggregated Architecture:
```
Storage: 100TB × $0.023/GB (S3) = $2,300/month
Cache: 10TB × $0.10/GB (SSD) = $1,000/month  
Compute: 20 × c6i.8xlarge = $35,040/month
Total: $38,340/month

Savings: $97,910/month (72% reduction)
```

## Drawbacks

1. **Latency Impact**: Remote fetches add 10-50ms latency
2. **Network Costs**: Increased data transfer costs
3. **Complexity**: More components to manage
4. **S3 Limitations**: Request rate limits, eventual consistency
5. **Cold Start**: Empty cache after broker restart

## Alternatives

### Alternative 1: Enhanced Tiered Storage
Improve existing tiered storage without full disaggregation
- **Pros**: Incremental change, lower risk
- **Cons**: Doesn't solve scaling problem

### Alternative 2: Shared Block Storage (EBS)
Use network-attached block storage
- **Pros**: Simpler than object storage
- **Cons**: More expensive, regional limitations

### Alternative 3: Distributed File System (HDFS)
Store segments in HDFS
- **Pros**: Proven technology
- **Cons**: Complex operations, another system to manage

### Alternative 4: BookKeeper Integration
Use Apache BookKeeper like Pulsar
- **Pros**: Purpose-built for logs
- **Cons**: Additional dependency, operational complexity

## Unresolved Questions

1. **Cache Sizing**: How much local cache is optimal?
2. **Prefetch Strategy**: How aggressive should prefetching be?
3. **Consistency Model**: Strong or eventual consistency for metadata?
4. **Storage Classes**: When to move to cheaper storage tiers?
5. **Multi-Region**: How to handle cross-region replication?
6. **Encryption**: Client-side or server-side encryption?
7. **Compliance**: How to handle data residency requirements?
8. **Monitoring**: What new metrics are critical?

## Implementation Guidance

### Prerequisites
- Object storage account (S3/GCS/Azure)
- High-bandwidth network (10+ Gbps)
- Local SSD cache (NVMe preferred)

### Development Phases

#### Phase 1: Storage Abstraction (3 months)
1. Abstract storage operations
2. Implement RemoteStorageManager
3. Add caching layer
4. Integrate with existing tiered storage

#### Phase 2: Metadata Management (2 months)
1. Segment manifest in KRaft
2. Efficient segment lookup
3. Cache coordination

#### Phase 3: Performance Optimization (2 months)
1. Implement prefetching
2. Optimize compression
3. Parallel operations
4. Rack-aware caching

#### Phase 4: Production Hardening (3 months)
1. Failure handling
2. Monitoring and metrics
3. Performance tuning
4. Migration tools

### Rollout Plan
1. **Dev/Test**: Prototype with small clusters
2. **Staging**: Full-scale testing with production-like loads
3. **Production Pilot**: Single topic/partition
4. **Gradual Rollout**: Percentage-based migration
5. **Full Migration**: All topics disaggregated

## References

- [Confluent Kora Engine](https://www.confluent.io/blog/kora-engine/)
- [AWS Aurora Architecture](https://aws.amazon.com/rds/aurora/)
- [Snowflake Architecture](https://www.snowflake.com/workloads/data-warehouse/)
- [Apache Pulsar Storage](https://pulsar.apache.org/docs/concepts-architecture-overview/)
- [KIP-405: Tiered Storage](https://cwiki.apache.org/confluence/display/KAFKA/KIP-405)
- [Current RemoteLogManager](../storage/src/main/java/org/apache/kafka/server/log/remote/storage/RemoteLogManager.java)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 5.0 (experimental), Kafka 6.0 (production)