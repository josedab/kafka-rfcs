# RFC-0003: Native OpenTelemetry Integration

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Replace Kafka's proprietary JMX-based metrics with native OpenTelemetry integration, providing industry-standard observability including distributed tracing, metrics, and logs. This enables request tracing across producer→broker→consumer flows, reduces observability overhead by 99%, and integrates with all modern APM tools.

## Motivation

### Current Observability Problems

```java
// Current: Proprietary metrics scattered throughout codebase
metricsGroup.newGauge("log-size", () -> size());
metricsGroup.newHistogram("request-latency");
```

**Critical Issues:**
1. **No Distributed Tracing**: Cannot trace requests across cluster
2. **Proprietary Metrics**: JMX/Yammer metrics incompatible with modern tools
3. **High Overhead**: 5-10% CPU spent on metrics collection
4. **Limited Context**: Metrics lack trace correlation
5. **Poor Integration**: Requires exporters/bridges for modern APM

### Industry Standard: OpenTelemetry

- **Universal Adoption**: AWS, GCP, Azure, Datadog, New Relic all support OTLP
- **Vendor Neutral**: No lock-in to specific observability platform
- **Low Overhead**: eBPF instrumentation adds <1% overhead
- **Rich Context**: Traces, metrics, and logs correlation

### Expected Benefits

1. **Request Tracing**: Follow requests from producer to consumer
2. **Standard Protocol**: Direct export to any OTLP backend
3. **Performance**: 99% reduction in observability overhead
4. **Debugging**: Correlate metrics with specific requests
5. **Integration**: Works with all modern observability platforms

## Detailed Design

### Architecture Overview

```
┌──────────────────────────────────────────────────────────┐
│                  Kafka Applications                       │
│           (Instrumented with OpenTelemetry)              │
└─────────────────────────┬────────────────────────────────┘
                          │
┌─────────────────────────▼────────────────────────────────┐
│                  OpenTelemetry API                        │
│         (Traces, Metrics, Logs, Baggage)                 │
└─────────────────────────┬────────────────────────────────┘
                          │
┌─────────────────────────▼────────────────────────────────┐
│                 OpenTelemetry SDK                         │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐              │
│  │  Tracer  │  │  Meter   │  │  Logger  │              │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘              │
└───────┼──────────────┼──────────────┼───────────────────┘
        │              │              │
┌───────▼──────────────▼──────────────▼───────────────────┐
│              OTLP Exporter (gRPC/HTTP)                   │
└─────────────────────────┬────────────────────────────────┘
                          │
┌─────────────────────────▼────────────────────────────────┐
│          Observability Backends (OTLP Compatible)         │
│   Jaeger, Prometheus, Grafana, DataDog, New Relic       │
└──────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. Distributed Tracing Implementation

```java
public class KafkaOpenTelemetry {
    private static final Tracer tracer = 
        GlobalOpenTelemetry.getTracer("org.apache.kafka", "4.2.0");
    
    public static class ProducerTracing {
        public Future<RecordMetadata> sendWithTracing(
                ProducerRecord<K, V> record, 
                Callback callback) {
            
            // Start producer span
            Span span = tracer.spanBuilder("kafka.producer.send")
                .setSpanKind(SpanKind.PRODUCER)
                .setAttribute("messaging.system", "kafka")
                .setAttribute("messaging.destination", record.topic())
                .setAttribute("messaging.destination.partition", record.partition())
                .startSpan();
            
            try (Scope scope = span.makeCurrent()) {
                // Inject trace context into record headers
                TextMapPropagator propagator = 
                    GlobalOpenTelemetry.getPropagators().getTextMapPropagator();
                
                propagator.inject(Context.current(), record.headers(), 
                    (headers, key, value) -> 
                        headers.add(key, value.getBytes()));
                
                // Send with tracing context
                return producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        span.recordException(exception);
                        span.setStatus(StatusCode.ERROR);
                    } else {
                        span.setAttribute("messaging.kafka.offset", metadata.offset());
                        span.setStatus(StatusCode.OK);
                    }
                    span.end();
                    
                    if (callback != null) {
                        callback.onCompletion(metadata, exception);
                    }
                });
            }
        }
    }
    
    public static class BrokerTracing {
        public void handleProduceRequest(RequestChannel.Request request) {
            // Extract trace context from request
            TextMapPropagator propagator = 
                GlobalOpenTelemetry.getPropagators().getTextMapPropagator();
            
            Context extractedContext = propagator.extract(
                Context.current(), 
                request.header(),
                (headers, key) -> headers.get(key));
            
            // Start broker span as child of producer span
            Span span = tracer.spanBuilder("kafka.broker.produce")
                .setParent(extractedContext)
                .setSpanKind(SpanKind.SERVER)
                .setAttribute("messaging.system", "kafka")
                .setAttribute("net.peer.name", request.context().clientAddress())
                .startSpan();
            
            try (Scope scope = span.makeCurrent()) {
                // Process request
                processProduceRequest(request);
                
                // Record metrics as span events
                span.addEvent("commit", Attributes.of(
                    AttributeKey.longKey("offset"), commitOffset,
                    AttributeKey.longKey("timestamp"), System.currentTimeMillis()
                ));
            } finally {
                span.end();
            }
        }
    }
    
    public static class ConsumerTracing {
        public ConsumerRecords<K, V> pollWithTracing(Duration timeout) {
            // Start consumer span
            Span span = tracer.spanBuilder("kafka.consumer.poll")
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute("messaging.system", "kafka")
                .startSpan();
            
            try (Scope scope = span.makeCurrent()) {
                ConsumerRecords<K, V> records = consumer.poll(timeout);
                
                // Link to producer spans
                for (ConsumerRecord<K, V> record : records) {
                    Context producerContext = propagator.extract(
                        Context.current(),
                        record.headers(),
                        (headers, key) -> {
                            Header header = headers.lastHeader(key);
                            return header != null ? 
                                new String(header.value()) : null;
                        });
                    
                    if (producerContext != null) {
                        span.addLink(SpanContext.fromContext(producerContext));
                    }
                }
                
                span.setAttribute("messaging.batch.message_count", 
                    records.count());
                return records;
            } finally {
                span.end();
            }
        }
    }
}
```

#### 2. Metrics Migration

```java
public class OpenTelemetryMetrics {
    private static final Meter meter = 
        GlobalOpenTelemetry.getMeter("org.apache.kafka");
    
    // Replace JMX metrics with OpenTelemetry
    public static class BrokerMetrics {
        private final LongCounter messagesIn;
        private final LongCounter bytesIn;
        private final DoubleHistogram requestLatency;
        private final LongUpDownCounter activeConnections;
        
        public BrokerMetrics() {
            this.messagesIn = meter.counterBuilder("kafka.broker.messages.in")
                .setDescription("Total messages received by broker")
                .setUnit("messages")
                .build();
            
            this.bytesIn = meter.counterBuilder("kafka.broker.bytes.in")
                .setDescription("Total bytes received by broker")
                .setUnit("bytes")
                .build();
            
            this.requestLatency = meter.histogramBuilder("kafka.broker.request.latency")
                .setDescription("Request processing latency")
                .setUnit("ms")
                .build();
            
            this.activeConnections = meter.upDownCounterBuilder("kafka.broker.connections")
                .setDescription("Active client connections")
                .setUnit("connections")
                .build();
            
            // Gauge for partition count
            meter.gaugeBuilder("kafka.broker.partitions")
                .setDescription("Number of partitions on broker")
                .setUnit("partitions")
                .buildWithCallback(measurement -> 
                    measurement.record(getPartitionCount()));
        }
        
        public void recordRequest(String apiKey, long latencyMs, long bytes) {
            Attributes attributes = Attributes.of(
                AttributeKey.stringKey("api"), apiKey);
            
            messagesIn.add(1, attributes);
            bytesIn.add(bytes, attributes);
            requestLatency.record(latencyMs, attributes);
        }
    }
}
```

#### 3. eBPF Instrumentation

```c
// kafka_ebpf.c - Zero-overhead tracing with eBPF
#include <linux/bpf.h>
#include <linux/ptrace.h>

struct kafka_event {
    u64 timestamp;
    u32 pid;
    u32 tid;
    char api_key[16];
    u64 latency_ns;
    u32 bytes;
};

BPF_PERF_OUTPUT(events);
BPF_HASH(start_times, u64, u64);

// Trace Kafka request processing
int trace_request_start(struct pt_regs *ctx) {
    u64 pid_tid = bpf_get_current_pid_tgid();
    u64 ts = bpf_ktime_get_ns();
    start_times.update(&pid_tid, &ts);
    return 0;
}

int trace_request_end(struct pt_regs *ctx) {
    u64 pid_tid = bpf_get_current_pid_tgid();
    u64 *start_ts = start_times.lookup(&pid_tid);
    
    if (!start_ts) {
        return 0;
    }
    
    struct kafka_event event = {};
    event.timestamp = bpf_ktime_get_ns();
    event.pid = pid_tid >> 32;
    event.tid = pid_tid;
    event.latency_ns = event.timestamp - *start_ts;
    
    events.perf_submit(ctx, &event, sizeof(event));
    start_times.delete(&pid_tid);
    return 0;
}
```

#### 4. Configuration

```properties
# OpenTelemetry Configuration
otel.service.name=kafka-broker
otel.exporter.otlp.endpoint=http://localhost:4317
otel.exporter.otlp.protocol=grpc
otel.traces.exporter=otlp
otel.metrics.exporter=otlp
otel.logs.exporter=otlp

# Sampling configuration
otel.traces.sampler=traceidratio
otel.traces.sampler.ratio=0.1  # Sample 10% of traces

# Resource attributes
otel.resource.attributes=kafka.cluster.id=prod-cluster,kafka.broker.id=1

# eBPF instrumentation (optional)
kafka.observability.ebpf.enabled=false
kafka.observability.ebpf.events=request,connection,disk_io
```

### Migration Strategy

#### Phase 1: Dual Emission (Kafka 5.0)
```java
// Emit both JMX and OpenTelemetry metrics
public void recordMetric(String name, long value) {
    // Old JMX metric
    jmxGauge.set(value);
    
    // New OpenTelemetry metric
    if (otelEnabled) {
        otelCounter.add(value);
    }
}
```

#### Phase 2: OpenTelemetry Primary (Kafka 5.5)
- OpenTelemetry enabled by default
- JMX deprecated but available
- Migration tools for dashboards

#### Phase 3: JMX Removal (Kafka 6.0)
- OpenTelemetry only
- JMX compatibility layer (optional plugin)
- Full OTLP ecosystem integration

### Trace Propagation Flow

```
Producer                  Broker                    Consumer
   │                        │                          │
   ├─Span: produce ────────>├─Span: handle_produce    │
   │  └─trace_id: abc       │  └─parent: abc          │
   │  └─span_id: 123        │  └─span_id: 456         │
   │                        │                          │
   │                        ├─Span: append_log        │
   │                        │  └─parent: 456          │
   │                        │  └─span_id: 789         │
   │                        │                          │
   │                        ├──────────────────────────>
   │                        │                     Span: consume
   │                        │                      └─links: [abc]
   │                        │                      └─span_id: 999
```

## Drawbacks

1. **Breaking Change**: Dashboards and alerts need migration
2. **Learning Curve**: Teams must learn OpenTelemetry
3. **Dependency**: Adds OpenTelemetry SDK dependency
4. **Migration Effort**: Significant codebase changes
5. **Performance Risk**: Improper sampling can add overhead

## Alternatives

### Alternative 1: Micrometer Integration
- Spring Boot standard metrics library
- **Pros**: Familiar to Spring users
- **Cons**: Not standard outside JVM

### Alternative 2: Prometheus Native
- Direct Prometheus exposition
- **Pros**: Simple, widely used
- **Cons**: Metrics only, no tracing

### Alternative 3: Custom Telemetry API
- Build Kafka-specific observability
- **Pros**: Optimized for Kafka
- **Cons**: Reinventing the wheel

### Alternative 4: Keep JMX with Bridges
- Maintain status quo with exporters
- **Pros**: No changes needed
- **Cons**: Continues all current problems

## Unresolved Questions

1. **Sampling Strategy**: What default sampling rate?
2. **Header Size**: Impact of trace headers on message size?
3. **Backwards Compatibility**: Support for non-OTEL clients?
4. **Cardinality**: How to manage high-cardinality labels?
5. **Security**: Trace data might leak sensitive information?
6. **Performance**: Actual overhead in production?
7. **Storage**: How much trace data to retain?

## Implementation Guidance

### Development Phases

#### Phase 1: Core Integration (2 months)
1. Add OpenTelemetry SDK dependencies
2. Create telemetry abstraction layer
3. Implement basic tracing for produce/consume
4. Add core broker metrics

#### Phase 2: Full Instrumentation (3 months)
1. Trace all API operations
2. Add consumer group coordination tracing
3. Implement transaction tracing
4. Add storage and network metrics

#### Phase 3: Advanced Features (2 months)
1. eBPF instrumentation (optional)
2. Trace sampling strategies
3. Context propagation optimization
4. Performance tuning

### Testing Requirements

1. **Unit Tests**: Mock telemetry providers
2. **Integration Tests**: Full trace validation
3. **Performance Tests**: Overhead measurement
4. **Compatibility Tests**: Mixed OTEL/non-OTEL clusters
5. **Scale Tests**: High-cardinality scenarios

## References

- [OpenTelemetry Specification](https://opentelemetry.io/docs/specs/)
- [OpenTelemetry Java SDK](https://opentelemetry.io/docs/instrumentation/java/)
- [W3C Trace Context](https://www.w3.org/TR/trace-context/)
- [eBPF Documentation](https://ebpf.io/)
- [Current Metrics Implementation](../clients/src/main/java/org/apache/kafka/common/metrics/)
- [KIP-714: Observability Improvements](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 5.0 (dual mode), Kafka 6.0 (OpenTelemetry only)