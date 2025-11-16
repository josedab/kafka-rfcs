# RFC-0017: QUIC Protocol Support for Apache Kafka

**Authors:** Apache Kafka Networking Team  
**Status:** Proposed  
**Created:** 2024-11-16  
**Discussion:** [KAFKA-XXXXX](https://issues.apache.org/jira/browse/KAFKA-XXXXX)

## Summary

This RFC proposes adding QUIC protocol support to Apache Kafka as an alternative transport layer alongside TCP. QUIC offers built-in encryption, multiplexed streams, zero-RTT connection establishment, and improved performance over lossy networks. This enhancement would particularly benefit cloud deployments, mobile clients, and cross-datacenter replication scenarios.

## Motivation

Modern network protocols have evolved beyond TCP's 40-year-old design. QUIC, standardized as RFC 9000, powers HTTP/3 and carries over 30% of internet traffic. Kafka's reliance on TCP creates several pain points that QUIC addresses:

### Current Problems with TCP

1. **Head-of-Line Blocking**: One lost packet blocks all data
2. **Connection Overhead**: 3-way handshake + TLS = multiple RTTs
3. **Poor Mobile Performance**: Connection migration issues
4. **Middlebox Interference**: TCP optimization often backfires
5. **No Native Multiplexing**: Multiple connections for parallelism

### QUIC Advantages for Kafka

- **0-RTT Connections**: Resume sessions instantly
- **Stream Multiplexing**: Independent partition streams
- **Connection Migration**: Seamless network changes
- **Built-in Encryption**: TLS 1.3 mandatory
- **Better Congestion Control**: Per-stream flow control
- **Reduced Latency**: 15-30% improvement over TCP+TLS

### Use Cases

1. **Cross-DC Replication**: Better performance over WAN
2. **Mobile/IoT Clients**: Handle network changes gracefully
3. **Cloud Deployments**: Optimize for virtualized networks
4. **Edge Computing**: Low-latency edge-to-cloud streaming

## Detailed Design

### 1. QUIC Transport Layer

Implement QUIC alongside existing TCP transport:

```java
public interface KafkaTransport {
    void connect(InetSocketAddress address);
    void send(ByteBuffer data);
    ByteBuffer receive();
    void close();
}

public class QUICTransport implements KafkaTransport {
    private final QuicChannel channel;
    private final Map<Integer, QuicStream> partitionStreams;
    
    public QUICTransport(QUICConfig config) {
        this.channel = QuicChannel.newBuilder()
            .sslContext(buildTLS13Context())
            .idleTimeout(config.idleTimeoutMs(), TimeUnit.MILLISECONDS)
            .maxStreamsPerConnection(config.maxStreams())
            .initialMaxData(config.initialWindowSize())
            .congestionControl(config.congestionAlgorithm()) // BBR, Cubic
            .build();
    }
    
    // Multiplexed streams per partition
    public QuicStream getOrCreateStream(TopicPartition tp) {
        return partitionStreams.computeIfAbsent(
            tp.hashCode(),
            id -> channel.createStream(id, BIDIRECTIONAL)
        );
    }
}
```

### 2. Wire Protocol Adaptation

Map Kafka protocol to QUIC streams:

```java
public class QUICRequestHandler {
    
    // Each request type gets its own stream
    public void handleRequest(Request request) {
        QuicStream stream = selectStream(request);
        
        switch (request.apiKey()) {
            case PRODUCE:
                // Use unidirectional stream for produce
                QuicStream produceStream = connection.createStream(UNIDIRECTIONAL);
                produceStream.write(request.serialize());
                produceStream.finish();
                break;
                
            case FETCH:
                // Use bidirectional stream for fetch
                QuicStream fetchStream = connection.createStream(BIDIRECTIONAL);
                fetchStream.write(request.serialize());
                ByteBuffer response = fetchStream.read();
                processFetchResponse(response);
                break;
                
            case METADATA:
                // Use reliable stream for metadata
                QuicStream metadataStream = getControlStream();
                metadataStream.writeReliable(request.serialize());
                break;
        }
    }
}
```

### 3. 0-RTT Implementation

Enable instant reconnection with cached credentials:

```java
public class ZeroRTTManager {
    private final Cache<String, SessionTicket> sessionCache;
    
    public QuicConnection connect0RTT(String brokerId) {
        SessionTicket ticket = sessionCache.get(brokerId);
        
        if (ticket != null && !ticket.isExpired()) {
            // 0-RTT connection with early data
            QuicConnection conn = QuicConnection.newBuilder()
                .sessionTicket(ticket)
                .earlyDataEnabled(true)
                .build();
            
            // Send non-idempotent requests after handshake
            conn.onHandshakeComplete(() -> {
                sendQueuedRequests(conn);
            });
            
            return conn;
        }
        
        // Fall back to 1-RTT
        return connect1RTT(brokerId);
    }
    
    public void saveSession(QuicConnection conn) {
        conn.getSessionTicket().ifPresent(ticket -> {
            sessionCache.put(conn.getRemoteId(), ticket);
        });
    }
}
```

### 4. Stream Multiplexing

Independent streams for parallel operations:

```java
public class MultiplexedQUICClient {
    
    // Stream pool per connection
    private class StreamPool {
        private final Queue<QuicStream> availableStreams;
        private final int maxStreams;
        
        public QuicStream borrowStream() {
            QuicStream stream = availableStreams.poll();
            if (stream == null && canCreateMore()) {
                stream = connection.createStream();
            }
            return stream;
        }
        
        public void returnStream(QuicStream stream) {
            if (stream.isHealthy()) {
                stream.reset();
                availableStreams.offer(stream);
            } else {
                stream.close();
            }
        }
    }
    
    // Parallel fetch from multiple partitions
    public CompletableFuture<List<Records>> parallelFetch(
        List<TopicPartition> partitions
    ) {
        return CompletableFuture.allOf(
            partitions.stream()
                .map(tp -> fetchPartition(tp))
                .toArray(CompletableFuture[]::new)
        ).thenApply(v -> 
            partitions.stream()
                .map(futures::get)
                .collect(Collectors.toList())
        );
    }
}
```

### 5. Connection Migration

Handle network changes seamlessly:

```java
public class ConnectionMigrationHandler {
    
    @EventHandler
    public void onNetworkChange(NetworkChangeEvent event) {
        // QUIC handles migration automatically
        for (QuicConnection conn : activeConnections) {
            if (conn.isAlive()) {
                // Update connection with new path
                conn.migratePath(event.getNewAddress());
                
                // Probe new path
                conn.sendPathChallenge();
                
                // Continue using connection without interruption
                log.info("Migrated connection {} to new path {}", 
                    conn.getId(), event.getNewAddress());
            }
        }
    }
    
    // Mobile client example
    public void handleMobileNetworkSwitch() {
        // WiFi -> Cellular transition
        // Connection ID remains same, IP changes
        // No reconnection needed, no data loss
        quicTransport.migrateTransparent();
    }
}
```

### 6. Advanced Congestion Control

Leverage QUIC's pluggable congestion control:

```java
public class CongestionControlConfig {
    
    public enum Algorithm {
        BBR,      // Google's BBR for high-bandwidth paths
        CUBIC,    // Default TCP-like behavior
        COPA,     // Delay-based for low latency
        PCC       // Performance-oriented control
    }
    
    public void configureForWorkload(WorkloadType type) {
        switch (type) {
            case CROSS_DC_REPLICATION:
                // BBR for high-bandwidth, high-latency links
                quicConfig.setCongestionControl(BBR);
                quicConfig.setInitialWindow(10_000_000); // 10MB
                break;
                
            case REAL_TIME_STREAMING:
                // COPA for consistent low latency
                quicConfig.setCongestionControl(COPA);
                quicConfig.setTargetDelay(5); // 5ms target
                break;
                
            case BULK_LOAD:
                // CUBIC for throughput
                quicConfig.setCongestionControl(CUBIC);
                quicConfig.setMaxWindow(100_000_000); // 100MB
                break;
        }
    }
}
```

### 7. Configuration

QUIC-specific configurations:

```properties
# QUIC Transport Settings
listeners=PLAINTEXT://localhost:9092,QUIC://localhost:9093
transport.protocol=QUIC                    # QUIC or TCP

# QUIC-specific settings
quic.streams.per.connection=100           # Max concurrent streams
quic.0rtt.enabled=true                    # Enable 0-RTT
quic.migration.enabled=true               # Connection migration
quic.congestion.algorithm=BBR             # BBR, CUBIC, COPA
quic.idle.timeout.ms=30000               # Idle connection timeout
quic.max.ack.delay.ms=25                 # ACK delay
quic.datagram.enabled=false              # Unreliable datagrams

# Stream settings
quic.stream.flow.control.window=1048576   # 1MB per stream
quic.connection.flow.control.window=10485760  # 10MB per connection
quic.stream.pool.size=50                  # Reusable stream pool

# Security
quic.tls.version=1.3                     # Always TLS 1.3
quic.token.validation=true               # Address validation tokens
quic.retry.enabled=true                  # Retry for amplification protection

# Performance tuning
quic.receive.buffer.size=4194304         # 4MB receive buffer
quic.send.buffer.size=4194304            # 4MB send buffer
quic.pacing.enabled=true                 # Packet pacing
```

### 8. Backward Compatibility

Support both TCP and QUIC clients:

```java
public class DualStackBroker {
    private final ServerSocketChannel tcpServer;
    private final QuicServer quicServer;
    
    public void start() {
        // Start TCP listener
        tcpServer = ServerSocketChannel.open();
        tcpServer.bind(new InetSocketAddress(tcpPort));
        
        // Start QUIC listener
        quicServer = QuicServer.newBuilder()
            .port(quicPort)
            .certificateChain(certChain)
            .privateKey(privateKey)
            .applicationProtocol("kafka/1.0")
            .build();
        
        // Accept both types of connections
        executorService.submit(this::acceptTCP);
        executorService.submit(this::acceptQUIC);
    }
    
    private void handleClient(NetworkClient client) {
        // Protocol-agnostic handling
        if (client.getTransportType() == QUIC) {
            configureQUICOptimizations(client);
        }
        
        // Same request processing for both
        requestHandler.handle(client);
    }
}
```

### 9. Monitoring and Metrics

QUIC-specific metrics:

```java
public class QUICMetrics {
    
    // Connection metrics
    @Metric("quic.connections.0rtt")
    private final Counter zeroRTTConnections;
    
    @Metric("quic.connections.migrated")
    private final Counter migratedConnections;
    
    @Metric("quic.streams.active")
    private final Gauge activeStreams;
    
    // Performance metrics
    @Metric("quic.rtt.smoothed")
    private final Histogram smoothedRTT;
    
    @Metric("quic.packets.lost.rate")
    private final Gauge packetLossRate;
    
    @Metric("quic.congestion.window")
    private final Gauge congestionWindow;
    
    // Security metrics
    @Metric("quic.handshakes.failed")
    private final Counter failedHandshakes;
    
    @Metric("quic.amplification.attacks.blocked")
    private final Counter blockedAttacks;
}
```

## Drawbacks

1. **Complexity**: QUIC is more complex than TCP
2. **CPU Overhead**: ~10-15% higher CPU usage due to userspace implementation
3. **Ecosystem Maturity**: Fewer debugging tools compared to TCP
4. **Firewall Issues**: Some firewalls block UDP/QUIC
5. **Library Dependencies**: Requires native QUIC libraries

## Alternatives

### Alternative 1: TCP Fast Open (TFO)
- **Pros**: Reduces handshake latency, simpler than QUIC
- **Cons**: Limited platform support, no multiplexing

### Alternative 2: HTTP/3 Wrapper
- **Pros**: Leverage existing HTTP/3 infrastructure
- **Cons**: Protocol mismatch, unnecessary HTTP overhead

### Alternative 3: Custom UDP Protocol
- **Pros**: Full control over protocol
- **Cons**: Reinventing the wheel, security risks

### Alternative 4: gRPC with HTTP/2
- **Pros**: Multiplexing, streaming, mature ecosystem
- **Cons**: Still uses TCP, higher overhead

## Unresolved Questions

1. **Library Choice**: Use quiche, mvfst, or implement custom?
2. **Default Transport**: When to make QUIC the default?
3. **Feature Flags**: Which QUIC features to expose vs. abstract?
4. **Migration Strategy**: How to migrate existing TCP deployments?
5. **Performance Targets**: Acceptable CPU overhead for QUIC benefits?

## Implementation Plan

### Phase 1: Prototype (2 months)
- [ ] Integrate QUIC library (quiche-based)
- [ ] Basic producer/consumer support
- [ ] Performance benchmarking

### Phase 2: Core Features (3 months)
- [ ] Stream multiplexing
- [ ] 0-RTT support
- [ ] Connection migration

### Phase 3: Integration (2 months)
- [ ] Wire protocol mapping
- [ ] Dual-stack broker support
- [ ] Client libraries (Java, Python)

### Phase 4: Optimization (2 months)
- [ ] Congestion control tuning
- [ ] Stream pool management
- [ ] Performance optimization

### Phase 5: Production (1 month)
- [ ] Monitoring and metrics
- [ ] Documentation
- [ ] Migration guide

## Metrics for Success

- **Latency**: 20-30% reduction in p99 latency
- **Connection Time**: 0-RTT for 80%+ reconnections
- **Network Resilience**: 50% fewer connection drops
- **Cross-DC Performance**: 2x throughput improvement
- **CPU Overhead**: Less than 15% increase

## References

- [RFC 9000: QUIC Transport Protocol](https://datatracker.ietf.org/doc/rfc9000/)
- [RFC 9001: QUIC TLS](https://datatracker.ietf.org/doc/rfc9001/)
- [Cloudflare QUIC Implementation](https://github.com/cloudflare/quiche)
- [Facebook mvfst](https://github.com/facebookincubator/mvfst)
- [QUIC Working Group](https://quicwg.org/)
- [HTTP/3 Explained](https://http3-explained.haxx.se/)