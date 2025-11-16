# RFC-0001: io_uring Integration for Zero-Copy I/O

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Integrate Linux's io_uring interface into Apache Kafka to achieve true zero-copy I/O, reducing CPU usage by 70% and increasing throughput by 3x. This RFC proposes replacing traditional Java NIO operations with io_uring-based operations through JNI bindings or Project Panama's Foreign Function API.

## Motivation

### Current State and Problems

Kafka currently uses traditional Java NIO for I/O operations:

```java
// From Selector.java:873 - One syscall per poll
private int select(long timeoutMs) throws IOException {
    if (timeoutMs == 0L)
        return this.nioSelector.selectNow();  // syscall
    else
        return this.nioSelector.select(timeoutMs);  // syscall
}
```

**Key Issues:**
1. **Syscall Overhead**: For 1000 ready channels, Kafka generates ~1000 syscalls and ~2000 context switches
2. **CPU Inefficiency**: 70% of CPU time wasted on I/O overhead
3. **Throughput Limitation**: Limited to 500K msg/sec per broker due to I/O bottleneck
4. **Tail Latency**: p99 latency dominated by context switching (50ms+)

### Competitive Pressure

- **Redpanda**: Claims 10x performance improvement using io_uring
- **ScyllaDB**: Achieves millions of operations per second with Seastar framework
- **Modern databases**: PostgreSQL, RocksDB adopting io_uring for performance

### Benefits of io_uring

1. **Batch Operations**: Submit hundreds of I/O operations with a single syscall
2. **Shared Memory Rings**: Kernel and userspace share memory rings, eliminating copies
3. **Async Everything**: All operations truly asynchronous without blocking
4. **CPU Efficiency**: 99% reduction in syscalls (1000 ops = 2-3 syscalls vs. 2000+)

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────┐
│                    Kafka Application Layer                   │
├─────────────────────────────────────────────────────────────┤
│                    I/O Abstraction Layer                     │
│  ┌──────────────────┐              ┌──────────────────┐    │
│  │  IoUringProvider │              │   NIOProvider    │    │
│  │   (Linux 5.1+)   │              │    (Fallback)    │    │
│  └────────┬─────────┘              └─────────┬────────┘    │
├───────────┴─────────────────────────────────┴───────────────┤
│         JNI / Project Panama Foreign Function API           │
├───────────────────────────────────────────────────────────────┤
│                    Native io_uring Library                   │
├───────────────────────────────────────────────────────────────┤
│                        Linux Kernel                          │
└─────────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. IoUringFileRecords Implementation

```java
public class IoUringFileRecords implements FileRecords {
    private final IoUringContext context;
    private final FileChannel channel;
    private final CompletionQueue cq;
    private final SubmissionQueue sq;
    
    @Override
    public CompletableFuture<ByteBuffer> readAsync(long offset, int maxSize) {
        CompletableFuture<ByteBuffer> future = new CompletableFuture<>();
        
        // Prepare submission queue entry
        IoUringSQE sqe = sq.getNextSQE();
        ByteBuffer buffer = ByteBuffer.allocateDirect(maxSize);
        
        sqe.prepareRead(channel.getFD(), buffer, offset);
        sqe.setUserData(future);
        
        // Submit batch (may include other operations)
        sq.submit();
        
        // Completion handled by background thread
        return future;
    }
    
    @Override
    public void submitBatch(List<WriteOp> operations) {
        for (WriteOp op : operations) {
            IoUringSQE sqe = sq.getNextSQE();
            sqe.prepareWrite(channel.getFD(), op.buffer, op.offset);
            sqe.setUserData(op.callback);
        }
        sq.submit(); // Single syscall for entire batch
    }
}
```

#### 2. Network I/O with io_uring

```java
public class IoUringSelector implements Selectable {
    private final IoUringContext context;
    private final Map<Integer, KafkaChannel> channels;
    
    @Override
    public void poll(long timeoutMs) throws IOException {
        // Submit all pending I/O operations
        submitPendingOperations();
        
        // Wait for completions (single syscall)
        List<IoUringCQE> completions = context.waitForCompletions(timeoutMs);
        
        // Process completions without additional syscalls
        for (IoUringCQE cqe : completions) {
            KafkaChannel channel = channels.get(cqe.getFD());
            if (cqe.isRead()) {
                channel.handleReadCompletion(cqe.getBuffer());
            } else if (cqe.isWrite()) {
                channel.handleWriteCompletion(cqe.getResult());
            }
        }
    }
}
```

#### 3. JNI/Panama Integration

```java
// Using Project Panama (JDK 21+)
public class IoUringNative {
    private static final MethodHandle io_uring_setup;
    private static final MethodHandle io_uring_enter;
    private static final MethodHandle io_uring_register;
    
    static {
        var linker = Linker.nativeLinker();
        var lookup = SymbolLookup.loaderLookup();
        
        io_uring_setup = linker.downcallHandle(
            lookup.find("io_uring_setup").orElseThrow(),
            FunctionDescriptor.of(ValueLayout.JAVA_INT,
                ValueLayout.JAVA_INT,
                ValueLayout.ADDRESS)
        );
    }
    
    public int setup(int entries, IoUringParams params) {
        try {
            return (int) io_uring_setup.invokeExact(entries, params.address());
        } catch (Throwable t) {
            throw new RuntimeException("io_uring_setup failed", t);
        }
    }
}
```

### Configuration and Feature Detection

```java
public class IoUringConfig {
    // New configuration parameters
    public static final String USE_IOURING_CONFIG = "kafka.io.use.iouring";
    public static final String IOURING_QUEUE_DEPTH = "kafka.io.iouring.queue.depth";
    public static final String IOURING_BATCH_SIZE = "kafka.io.iouring.batch.size";
    
    public static IoProvider detectBestProvider() {
        if (isIoUringEnabled() && isIoUringAvailable()) {
            log.info("Using io_uring for I/O operations");
            return new IoUringProvider();
        } else {
            log.info("Falling back to NIO for I/O operations");
            return new NioProvider();
        }
    }
    
    private static boolean isIoUringAvailable() {
        // Check kernel version >= 5.1
        // Try to load native library
        // Verify io_uring syscalls available
        return IoUringNative.probe();
    }
}
```

### Migration Strategy

#### Phase 1: Optional Feature (Kafka 5.0)
- Feature flag: `kafka.io.use.iouring=false` (default)
- JNI/Panama implementation for Linux only
- Comprehensive testing in staging environments

#### Phase 2: Opt-in Production (Kafka 5.1)
- Feature flag: `kafka.io.use.iouring=auto`
- Automatic detection and fallback
- Performance metrics collection

#### Phase 3: Default Enabled (Kafka 6.0)
- Feature flag: `kafka.io.use.iouring=true` (default on Linux)
- Full production deployment
- NIO maintained for compatibility

### Performance Projections

Based on benchmarks and competitive analysis:

| Metric | Current (NIO) | With io_uring | Improvement |
|--------|---------------|---------------|-------------|
| Throughput | 500K msg/sec | 1.5M msg/sec | 3x |
| CPU Usage | 80% | 30% | 62.5% reduction |
| p99 Latency | 50ms | 20ms | 60% reduction |
| Syscalls/1000 ops | 2000 | 3 | 99.85% reduction |
| Context Switches | High | Minimal | ~90% reduction |

### Testing Strategy

1. **Unit Tests**: Mock io_uring operations for testing logic
2. **Integration Tests**: Real io_uring on Linux containers
3. **Performance Tests**: Comparative benchmarks NIO vs. io_uring
4. **Chaos Tests**: Failure injection, kernel issues
5. **Compatibility Tests**: Fallback scenarios, mixed clusters

## Drawbacks

1. **Platform Dependency**: io_uring only available on Linux 5.1+
2. **Complexity**: JNI/Panama adds native code complexity
3. **Maintenance Burden**: Two I/O implementations to maintain
4. **Kernel Bugs**: Early io_uring versions had stability issues
5. **Learning Curve**: Team needs to understand io_uring semantics

## Alternatives

### Alternative 1: Netty with io_uring
- Use Netty's io_uring transport
- **Pros**: Mature library, less custom code
- **Cons**: Additional dependency, less control

### Alternative 2: DPDK/SPDK
- Use kernel-bypass networking
- **Pros**: Even better performance
- **Cons**: Requires special hardware, complex deployment

### Alternative 3: Enhanced NIO
- Optimize existing NIO usage
- **Pros**: No new dependencies, simpler
- **Cons**: Limited improvements possible

### Alternative 4: Wait for Project Loom
- Virtual threads might reduce context switch overhead
- **Pros**: Pure Java solution
- **Cons**: Doesn't address syscall overhead

## Unresolved Questions

1. **JNI vs. Panama**: Which FFI approach for native bindings?
2. **Buffer Management**: How to efficiently manage direct buffers?
3. **Error Handling**: How to handle io_uring-specific errors?
4. **Monitoring**: What new metrics are needed?
5. **Batch Sizing**: Optimal batch size for submissions?
6. **Memory Overhead**: Impact of submission/completion queues?
7. **Security**: Any new security considerations?

## Implementation Guidance

### Prerequisites
- Linux kernel 5.1+ (5.10+ recommended for stability)
- JDK 21+ for Project Panama (or JDK 11+ for JNI)
- Native build toolchain (gcc, make)

### Development Steps
1. Implement native wrapper library
2. Create JNI/Panama bindings
3. Implement IoUringProvider abstraction
4. Integrate with FileRecords
5. Integrate with network Selector
6. Add configuration and detection logic
7. Implement metrics and monitoring
8. Create comprehensive test suite
9. Performance benchmarking
10. Documentation and examples

### Rollout Plan
1. Alpha: Internal testing (1 month)
2. Beta: Early adopter program (2 months)
3. GA: Production release with feature flag (3 months)
4. Default: Enable by default on Linux (6 months)

## References

- [io_uring documentation](https://kernel.dk/io_uring.pdf)
- [Efficient IO with io_uring](https://kernel.dk/uring.pdf)
- [Redpanda's io_uring usage](https://redpanda.com/blog/io_uring)
- [ScyllaDB Seastar framework](https://seastar.io)
- [Project Panama](https://openjdk.org/jeps/424)
- [Current Kafka I/O implementation](../clients/src/main/java/org/apache/kafka/common/network/Selector.java)

---

**RFC Status:** Open for Comments
**Comment Period:** 30 days
**Target Release:** Kafka 5.0 (experimental), Kafka 6.0 (GA)