# Disaggregated Storage for Apache Kafka

Implementation of RFC-0002: Disaggregated Storage Architecture.

## Overview

This package transforms Kafka from tightly-coupled compute and storage to a fully disaggregated architecture where brokers become stateless compute nodes and data resides primarily in object storage (S3/GCS/Azure).

## Key Benefits

- **10-second broker scaling** - Add/remove brokers instantly without data replication
- **80% cost reduction** - Object storage costs 6.5x less than SSD
- **Infinite retention** - No broker disk capacity limits
- **Stateless brokers** - Simplified operations, brokers are cattle not pets
- **Better availability** - Broker failures don't lose data

## Architecture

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
└────────────────────────────────────────────────────────────┘
```

## Core Components

### DisaggregatedLog
Main log implementation that coordinates between cache and remote storage.

### StreamingRemoteStorageManager
Handles async uploads/downloads to/from object storage with:
- Compression (Zstd)
- Multipart uploads for large segments
- Parallel operations

### IntelligentLocalCache
Local SSD cache for hot data with:
- Configurable eviction policies (LRU, LFU, FIFO)
- Bloom filters for quick lookups
- Automatic prefetching

### DisaggregatedMetadata
Metadata management stored in KRaft consensus log:
- Partition manifests
- Segment locations
- Retention policies

## Configuration

### Server Properties

```properties
# Storage mode: hybrid, cache-only, or disaggregated
storage.mode=disaggregated

# Local cache size in GB
cache.size.gb=100

# Remote storage configuration
remote.storage.bucket=my-kafka-bucket
remote.storage.endpoint=s3.amazonaws.com
remote.storage.region=us-east-1

# Performance tuning
prefetch.segments=3
prefetch.enabled=true
compression.enabled=true
upload.threads=10
download.threads=20

# Advanced options
broker.rack.aware.cache=true
```

### Programmatic Configuration

```java
DisaggregatedLogConfig config = DisaggregatedLogConfig.builder()
    .storageBucket("my-kafka-bucket")
    .cacheSize(100L * 1024 * 1024 * 1024) // 100GB
    .storageMode(StorageMode.DISAGGREGATED)
    .prefetchEnabled(true)
    .compressionEnabled(true)
    .build();
```

## Migration Path

### Phase 1: Hybrid Mode (Kafka 5.0)
```properties
storage.mode=hybrid
cache.size.gb=100
remote.storage.bucket=my-kafka-bucket
```
- Local storage with aggressive deletion after upload
- Compatible with existing Kafka deployments
- Safe rollback possible

### Phase 2: Cache-Only Mode (Kafka 5.5)
```properties
storage.mode=cache-only
cache.size.gb=50
remote.storage.primary=true
```
- Local storage becomes pure cache
- Primary data in remote storage
- Reduced local disk requirements

### Phase 3: Full Disaggregation (Kafka 6.0)
```properties
storage.mode=disaggregated
broker.rack.aware.cache=true
prefetch.segments=3
```
- Completely stateless brokers
- No persistent local storage required
- Maximum cost savings

## Performance Optimizations

1. **Prefetching** - Predict and fetch next segments for sequential reads
2. **Compression** - Compress with Zstd before upload (50-70% size reduction)
3. **Parallel Operations** - Concurrent uploads/downloads
4. **Rack Awareness** - Cache data close to consumers
5. **Multi-tier Caching** - Memory → SSD → Remote storage

## Cost Analysis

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

## Limitations

1. **Latency** - Remote fetches add 10-50ms latency for cache misses
2. **Network Costs** - Increased data transfer costs
3. **S3 Limits** - Request rate limits, eventual consistency
4. **Cold Start** - Empty cache after broker restart

## Monitoring

Key metrics to monitor:
- Cache hit rate
- Remote fetch latency
- Upload/download throughput
- Cache eviction rate
- Object storage costs

## References

- [RFC-0002: Disaggregated Storage Architecture](../../../../../../../rfcs/0002-disaggregated-storage.md)
- [Confluent Kora Engine](https://www.confluent.io/blog/kora-engine/)
- [AWS Aurora Architecture](https://aws.amazon.com/rds/aurora/)
- [KIP-405: Tiered Storage](https://cwiki.apache.org/confluence/display/KAFKA/KIP-405)
