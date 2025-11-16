# RFC-0018: eBPF-Based Zero-Overhead Tracing for Apache Kafka

**Authors:** Apache Kafka Performance Team  
**Status:** Proposed  
**Created:** 2024-11-16  
**Discussion:** [KAFKA-XXXXX](https://issues.apache.org/jira/browse/KAFKA-XXXXX)

## Summary

This RFC proposes integrating eBPF (extended Berkeley Packet Filter) technology into Apache Kafka for zero-overhead, kernel-level tracing and observability. eBPF programs run in kernel space, providing deep insights into system behavior without the performance penalties of traditional instrumentation. This would enable production-grade debugging, performance analysis, and security monitoring with near-zero impact on throughput and latency.

## Motivation

Current observability approaches in Kafka have significant limitations:

### Current Problems

1. **Performance Impact**: JMX and application-level metrics add 5-15% overhead
2. **Sampling Trade-offs**: Must choose between visibility and performance
3. **Blind Spots**: Can't see kernel-level events (syscalls, network stack)
4. **Heisenberg Effect**: Observing the system changes its behavior
5. **Limited Granularity**: Can't trace individual requests efficiently

### eBPF Advantages

- **Zero Overhead**: Runs in kernel space, no context switches
- **Full Visibility**: Trace from network card to application
- **Dynamic Instrumentation**: Attach/detach probes without restart
- **Kernel Integration**: See TCP retransmits, disk I/O, scheduling
- **Production Safe**: Verified programs can't crash system

### Use Cases

1. **Performance Debugging**: Find bottlenecks without performance impact
2. **Request Tracing**: Follow individual messages through the system
3. **Security Monitoring**: Detect anomalous system calls
4. **Capacity Planning**: Understand resource usage patterns
5. **Network Analysis**: TCP-level insights for replication issues

## Detailed Design

### 1. eBPF Probe Architecture

Deploy eBPF programs at strategic points:

```c
// Kernel-side eBPF program for request tracing
SEC("uprobe/kafka_process_request")
int trace_kafka_request(struct pt_regs *ctx) {
    // Extract request details from registers
    u64 request_id = PT_REGS_PARM1(ctx);
    u32 api_key = PT_REGS_PARM2(ctx);
    u64 timestamp = bpf_ktime_get_ns();
    
    // Store in ring buffer for userspace
    struct kafka_request_event event = {
        .timestamp = timestamp,
        .request_id = request_id,
        .api_key = api_key,
        .cpu = bpf_get_smp_processor_id(),
    };
    
    bpf_ringbuf_output(&requests, &event, sizeof(event), 0);
    return 0;
}

// Track network events
SEC("kprobe/tcp_sendmsg")
int trace_tcp_send(struct pt_regs *ctx) {
    struct sock *sk = (struct sock *)PT_REGS_PARM1(ctx);
    size_t size = PT_REGS_PARM3(ctx);
    
    // Filter for Kafka ports
    u16 port = sk->__sk_common.skc_dport;
    if (port != 9092 && port != 9093) {
        return 0;
    }
    
    // Record network transmission
    struct network_event event = {
        .timestamp = bpf_ktime_get_ns(),
        .bytes = size,
        .port = port,
        .direction = OUTBOUND,
    };
    
    bpf_perf_event_output(ctx, &network_events, 
                         BPF_F_CURRENT_CPU, &event, sizeof(event));
    return 0;
}
```

### 2. Userspace Controller

Manage eBPF programs from Java:

```java
public class EBPFTraceController {
    private final LibBPF bpf;
    private final Map<ProbeType, BPFProgram> programs;
    private final RingBuffer eventBuffer;
    
    public void enableTracing(TraceProfile profile) {
        // Load and attach eBPF programs
        for (ProbePoint probe : profile.getProbes()) {
            BPFProgram prog = loadProgram(probe.getProgramPath());
            
            // Attach to kernel or userspace probe
            switch (probe.getType()) {
                case UPROBE:
                    prog.attachUprobe(
                        getPid(),
                        probe.getSymbol(),
                        probe.getOffset()
                    );
                    break;
                    
                case KPROBE:
                    prog.attachKprobe(probe.getKernelFunction());
                    break;
                    
                case TRACEPOINT:
                    prog.attachTracepoint(
                        probe.getCategory(),
                        probe.getName()
                    );
                    break;
                    
                case XDP:
                    prog.attachXDP(probe.getInterface());
                    break;
            }
            
            programs.put(probe.getType(), prog);
        }
        
        // Start event collection
        startEventProcessor();
    }
    
    private void startEventProcessor() {
        eventBuffer = new RingBuffer(programs.get(UPROBE), "requests");
        
        eventBuffer.poll(event -> {
            KafkaRequestEvent req = parseEvent(event);
            
            // Update metrics without overhead
            metrics.recordRequest(
                req.getApiKey(),
                req.getDuration(),
                req.getCpu()
            );
            
            // Forward to analysis pipeline
            if (isInteresting(req)) {
                analysisPipeline.process(req);
            }
        });
    }
}
```

### 3. Request Flow Tracing

Complete request lifecycle visibility:

```java
public class RequestFlowTracer {
    
    // Trace request through all layers
    public RequestTrace traceRequest(String requestId) {
        RequestTrace trace = new RequestTrace(requestId);
        
        // Network arrival (XDP/TC)
        trace.addEvent(getNetworkArrival(requestId));
        
        // Kernel TCP processing
        trace.addEvent(getTCPProcessing(requestId));
        
        // JVM network thread
        trace.addEvent(getJVMNetworkThread(requestId));
        
        // Request queue time
        trace.addEvent(getQueueTime(requestId));
        
        // Handler processing
        trace.addEvent(getHandlerProcessing(requestId));
        
        // Log append (io_uring/write)
        trace.addEvent(getLogAppend(requestId));
        
        // Replication
        trace.addEvent(getReplication(requestId));
        
        // Response generation
        trace.addEvent(getResponseGeneration(requestId));
        
        // Network transmission
        trace.addEvent(getNetworkTransmit(requestId));
        
        return trace;
    }
}

// eBPF program to track request flow
SEC("uprobe/kafka_request_handler")
int trace_request_flow(struct pt_regs *ctx) {
    u64 request_id = PT_REGS_PARM1(ctx);
    
    // Use BPF map to track request state
    struct request_state *state = bpf_map_lookup_elem(&request_states, &request_id);
    if (!state) {
        // First time seeing this request
        struct request_state new_state = {
            .start_time = bpf_ktime_get_ns(),
            .current_stage = STAGE_RECEIVED,
        };
        bpf_map_update_elem(&request_states, &request_id, &new_state, BPF_ANY);
    } else {
        // Update stage and calculate duration
        u64 now = bpf_ktime_get_ns();
        u64 stage_duration = now - state->last_transition;
        
        // Record stage timing
        struct stage_event event = {
            .request_id = request_id,
            .stage = state->current_stage,
            .duration_ns = stage_duration,
        };
        bpf_perf_event_output(ctx, &stage_events, BPF_F_CURRENT_CPU, 
                             &event, sizeof(event));
        
        // Advance to next stage
        state->current_stage++;
        state->last_transition = now;
        bpf_map_update_elem(&request_states, &request_id, state, BPF_EXIST);
    }
    
    return 0;
}
```

### 4. Performance Analysis

Zero-overhead performance profiling:

```c
// CPU profiling without overhead
SEC("perf_event")
int profile_cpu(struct bpf_perf_event_data *ctx) {
    u64 id = bpf_get_current_pid_tgid();
    u32 pid = id >> 32;
    
    // Only profile Kafka processes
    if (!is_kafka_pid(pid)) {
        return 0;
    }
    
    // Get stack trace
    struct stacktrace_event event = {};
    event.pid = pid;
    event.cpu = bpf_get_smp_processor_id();
    event.timestamp = bpf_ktime_get_ns();
    
    // Capture kernel and user stacks
    event.kernel_stack_id = bpf_get_stackid(ctx, &stack_traces, 
                                            KERN_STACKID_FLAGS);
    event.user_stack_id = bpf_get_stackid(ctx, &stack_traces, 
                                          USER_STACKID_FLAGS);
    
    bpf_perf_event_output(ctx, &stacktrace_events, BPF_F_CURRENT_CPU,
                         &event, sizeof(event));
    
    return 0;
}

// Off-CPU analysis
SEC("kprobe/finish_task_switch")
int trace_off_cpu(struct pt_regs *ctx) {
    struct task_struct *prev = (struct task_struct *)PT_REGS_PARM1(ctx);
    u32 pid = prev->pid;
    
    if (!is_kafka_pid(pid)) {
        return 0;
    }
    
    u64 ts = bpf_ktime_get_ns();
    
    // Record when thread goes off-CPU
    struct off_cpu_event event = {
        .pid = pid,
        .timestamp = ts,
        .state = prev->state,
    };
    
    // Store start time for duration calculation
    bpf_map_update_elem(&off_cpu_start, &pid, &ts, BPF_ANY);
    
    return 0;
}
```

### 5. Network Diagnostics

Deep network stack visibility:

```c
// TCP retransmission tracking
SEC("tracepoint/tcp/tcp_retransmit_skb")
int trace_tcp_retrans(struct trace_event_raw_tcp_event_sk_skb *ctx) {
    u16 sport = ctx->sport;
    u16 dport = ctx->dport;
    
    // Filter for Kafka ports
    if (!is_kafka_port(sport) && !is_kafka_port(dport)) {
        return 0;
    }
    
    struct tcp_retrans_event event = {
        .timestamp = bpf_ktime_get_ns(),
        .saddr = ctx->saddr,
        .daddr = ctx->daddr,
        .sport = sport,
        .dport = dport,
        .state = ctx->state,
    };
    
    // Increment retransmission counter
    u64 *count = bpf_map_lookup_elem(&retrans_counts, &dport);
    if (count) {
        __sync_fetch_and_add(count, 1);
    }
    
    bpf_ringbuf_output(&tcp_events, &event, sizeof(event), 0);
    return 0;
}

// Congestion window tracking
SEC("kprobe/tcp_cong_control")
int trace_congestion(struct pt_regs *ctx) {
    struct sock *sk = (struct sock *)PT_REGS_PARM1(ctx);
    struct tcp_sock *tp = tcp_sk(sk);
    
    struct congestion_event event = {
        .timestamp = bpf_ktime_get_ns(),
        .snd_cwnd = tp->snd_cwnd,
        .snd_ssthresh = tp->snd_ssthresh,
        .srtt_us = tp->srtt_us >> 3,
        .packets_out = tp->packets_out,
    };
    
    bpf_perf_event_output(ctx, &congestion_events, 
                         BPF_F_CURRENT_CPU, &event, sizeof(event));
    return 0;
}
```

### 6. Security Monitoring

Detect suspicious behavior:

```c
// Monitor file access patterns
SEC("kprobe/do_sys_open")
int trace_file_open(struct pt_regs *ctx) {
    char *filename = (char *)PT_REGS_PARM2(ctx);
    char buf[256];
    
    bpf_probe_read_str(buf, sizeof(buf), filename);
    
    // Check for suspicious access patterns
    if (strstr(buf, "/etc/passwd") || 
        strstr(buf, "/proc/") ||
        strstr(buf, "../")) {
        
        struct security_event event = {
            .timestamp = bpf_ktime_get_ns(),
            .pid = bpf_get_current_pid_tgid() >> 32,
            .type = SUSPICIOUS_FILE_ACCESS,
        };
        
        bpf_probe_read_str(event.details, sizeof(event.details), buf);
        bpf_perf_event_output(ctx, &security_events, 
                             BPF_F_CURRENT_CPU, &event, sizeof(event));
    }
    
    return 0;
}

// Monitor system calls
SEC("raw_tracepoint/sys_enter")
int trace_syscall(struct bpf_raw_tracepoint_args *ctx) {
    int syscall_id = ctx->args[1];
    
    // Track unusual syscalls for Kafka
    if (is_suspicious_syscall(syscall_id)) {
        struct syscall_event event = {
            .timestamp = bpf_ktime_get_ns(),
            .syscall_id = syscall_id,
            .pid = bpf_get_current_pid_tgid() >> 32,
        };
        
        bpf_ringbuf_output(&syscall_events, &event, sizeof(event), 0);
    }
    
    return 0;
}
```

### 7. Configuration

eBPF tracing configuration:

```properties
# eBPF Tracing Configuration
ebpf.enabled=true
ebpf.programs.path=/opt/kafka/ebpf/

# Probe Points
ebpf.probes.request.enabled=true
ebpf.probes.network.enabled=true
ebpf.probes.storage.enabled=true
ebpf.probes.cpu.enabled=false
ebpf.probes.memory.enabled=false

# Performance Profiling
ebpf.profiling.enabled=true
ebpf.profiling.frequency.hz=99        # Sample at 99 Hz
ebpf.profiling.stack.depth=127        # Max stack frames

# Request Tracing
ebpf.trace.sample.rate=0.01          # Trace 1% of requests
ebpf.trace.slow.threshold.ms=100     # Trace all slow requests
ebpf.trace.buffer.size.mb=128        # Ring buffer size

# Network Analysis
ebpf.network.capture.payload=false    # Don't capture data
ebpf.network.track.retrans=true      # Track TCP retransmissions
ebpf.network.track.congestion=true   # Monitor congestion window

# Security Monitoring
ebpf.security.enabled=false          # Disabled by default
ebpf.security.suspicious.syscalls=execve,ptrace,setuid
ebpf.security.alert.command=/opt/kafka/bin/security-alert.sh

# Output Configuration
ebpf.export.format=json              # json or binary
ebpf.export.endpoint=http://localhost:9090/metrics
ebpf.export.interval.seconds=10
```

### 8. Integration with Existing Metrics

Unified observability:

```java
public class UnifiedObservability {
    private final EBPFTraceController ebpf;
    private final OpenTelemetryExporter otel;
    private final MetricsRegistry metrics;
    
    public void exportMetrics() {
        // Combine eBPF and application metrics
        
        // eBPF provides kernel-level metrics
        ebpf.getMetrics().forEach(metric -> {
            otel.record(
                metric.getName(),
                metric.getValue(),
                metric.getLabels(),
                metric.getTimestamp()
            );
        });
        
        // Application metrics for business logic
        metrics.getAll().forEach(metric -> {
            otel.record(
                metric.getName(),
                metric.getValue(),
                metric.getTags(),
                System.currentTimeMillis()
            );
        });
        
        // Correlate traces
        ebpf.getTraces().forEach(trace -> {
            otel.addSpan(
                trace.getRequestId(),
                trace.getOperation(),
                trace.getStartTime(),
                trace.getDuration(),
                trace.getAttributes()
            );
        });
    }
    
    // Generate flame graphs from eBPF data
    public FlameGraph generateFlameGraph(Duration period) {
        List<StackTrace> stacks = ebpf.getStackTraces(period);
        return FlameGraphBuilder.build(stacks);
    }
    
    // Detect performance anomalies
    public List<Anomaly> detectAnomalies() {
        // Use eBPF data for anomaly detection
        List<Anomaly> anomalies = new ArrayList<>();
        
        // Detect unusual syscall patterns
        if (ebpf.getSyscallRate() > threshold) {
            anomalies.add(new Anomaly(
                "High syscall rate detected",
                Severity.WARNING
            ));
        }
        
        // Detect network issues
        if (ebpf.getRetransmissionRate() > 0.01) {
            anomalies.add(new Anomaly(
                "High TCP retransmission rate",
                Severity.ERROR
            ));
        }
        
        return anomalies;
    }
}
```

## Drawbacks

1. **Linux-Only**: eBPF requires Linux kernel 4.4+
2. **Kernel Version Dependencies**: Features vary by kernel version
3. **Privilege Requirements**: Needs CAP_SYS_ADMIN or root
4. **Complexity**: Requires understanding of kernel internals
5. **Limited Portability**: eBPF programs are architecture-specific

## Alternatives

### Alternative 1: SystemTap
- **Pros**: More mature, scriptable
- **Cons**: Higher overhead, less safe

### Alternative 2: DTrace (for non-Linux)
- **Pros**: Available on BSD, macOS, Solaris
- **Cons**: Not available on Linux, different syntax

### Alternative 3: Enhanced JVM Profiling
- **Pros**: Platform independent, easier to use
- **Cons**: Can't see kernel events, higher overhead

### Alternative 4: External APM Tools
- **Pros**: Full-featured, vendor support
- **Cons**: Cost, vendor lock-in, overhead

## Unresolved Questions

1. **Kernel Version Requirements**: Minimum kernel version to support?
2. **Container Support**: How to handle containerized deployments?
3. **Program Distribution**: Ship pre-compiled or compile on deployment?
4. **Security Model**: How to safely run user-provided eBPF programs?
5. **Fallback Strategy**: What to do on non-Linux systems?

## Implementation Plan

### Phase 1: Core Infrastructure (2 months)
- [ ] eBPF loader and manager
- [ ] Basic request tracing probes
- [ ] Ring buffer integration

### Phase 2: Network Analysis (1 month)
- [ ] TCP metrics collection
- [ ] Retransmission tracking
- [ ] Congestion monitoring

### Phase 3: Performance Profiling (2 months)
- [ ] CPU profiling
- [ ] Off-CPU analysis
- [ ] Flame graph generation

### Phase 4: Integration (1 month)
- [ ] OpenTelemetry export
- [ ] Metrics aggregation
- [ ] Dashboard templates

### Phase 5: Advanced Features (2 months)
- [ ] Security monitoring
- [ ] Custom probe support
- [ ] Anomaly detection

## Metrics for Success

- **Performance Impact**: < 0.1% overhead
- **Visibility**: 100% request tracing capability
- **Deployment**: 50% of Linux deployments using eBPF
- **Issue Detection**: 3x faster root cause analysis
- **Coverage**: Trace from network to disk

## References

- [eBPF.io Documentation](https://ebpf.io/)
- [BPF Performance Tools (Brendan Gregg)](http://www.brendangregg.com/bpf-performance-tools-book.html)
- [Linux Kernel BPF Documentation](https://www.kernel.org/doc/html/latest/bpf/)
- [libbpf Library](https://github.com/libbpf/libbpf)
- [BCC Tools](https://github.com/iovisor/bcc)
- [Cilium eBPF Go Library](https://github.com/cilium/ebpf)