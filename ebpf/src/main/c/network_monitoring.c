// SPDX-License-Identifier: GPL-2.0 OR BSD-3-Clause
/* Copyright (c) Apache Software Foundation */

#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <linux/tcp.h>
#include <linux/in.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include <bpf/bpf_endian.h>

#define KAFKA_PORT_9092 9092
#define KAFKA_PORT_9093 9093

enum direction {
    INBOUND = 0,
    OUTBOUND = 1
};

// Network transmission event
struct network_event {
    __u64 timestamp;
    __u64 bytes;
    __u32 saddr;
    __u32 daddr;
    __u16 sport;
    __u16 dport;
    __u8 direction;
    __u8 reserved[3];
};

// TCP retransmission event
struct tcp_retrans_event {
    __u64 timestamp;
    __u32 saddr;
    __u32 daddr;
    __u16 sport;
    __u16 dport;
    __u32 state;
};

// Congestion window event
struct congestion_event {
    __u64 timestamp;
    __u32 snd_cwnd;
    __u32 snd_ssthresh;
    __u32 srtt_us;
    __u32 packets_out;
    __u16 port;
    __u16 reserved;
};

// Define BPF maps
struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 512 * 1024);
} network_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} tcp_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} congestion_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 1024);
    __type(key, __u16);
    __type(value, __u64);
} retrans_counts SEC(".maps");

// Helper to check if port is a Kafka port
static __always_inline bool is_kafka_port(__u16 port) {
    // Convert from network byte order
    __u16 host_port = bpf_ntohs(port);
    return (host_port == KAFKA_PORT_9092 || host_port == KAFKA_PORT_9093);
}

// Trace TCP send operations
SEC("kprobe/tcp_sendmsg")
int trace_tcp_send(struct pt_regs *ctx) {
    struct sock *sk;
    struct network_event *event;
    size_t size;
    __u16 dport;

    sk = (struct sock *)PT_REGS_PARM1(ctx);
    size = PT_REGS_PARM3(ctx);

    // Read destination port
    bpf_probe_read_kernel(&dport, sizeof(dport), &sk->__sk_common.skc_dport);

    // Filter for Kafka ports
    if (!is_kafka_port(dport))
        return 0;

    // Allocate and populate event
    event = bpf_ringbuf_reserve(&network_events, sizeof(*event), 0);
    if (!event)
        return 0;

    event->timestamp = bpf_ktime_get_ns();
    event->bytes = size;
    event->dport = bpf_ntohs(dport);
    event->direction = OUTBOUND;

    bpf_probe_read_kernel(&event->sport, sizeof(event->sport),
                          &sk->__sk_common.skc_num);
    bpf_probe_read_kernel(&event->saddr, sizeof(event->saddr),
                          &sk->__sk_common.skc_rcv_saddr);
    bpf_probe_read_kernel(&event->daddr, sizeof(event->daddr),
                          &sk->__sk_common.skc_daddr);

    bpf_ringbuf_submit(event, 0);
    return 0;
}

// Trace TCP receive operations
SEC("kprobe/tcp_cleanup_rbuf")
int trace_tcp_recv(struct pt_regs *ctx) {
    struct sock *sk;
    struct network_event *event;
    int copied;
    __u16 sport;

    sk = (struct sock *)PT_REGS_PARM1(ctx);
    copied = PT_REGS_PARM2(ctx);

    if (copied <= 0)
        return 0;

    // Read source port
    bpf_probe_read_kernel(&sport, sizeof(sport), &sk->__sk_common.skc_dport);

    // Filter for Kafka ports
    if (!is_kafka_port(sport))
        return 0;

    // Allocate and populate event
    event = bpf_ringbuf_reserve(&network_events, sizeof(*event), 0);
    if (!event)
        return 0;

    event->timestamp = bpf_ktime_get_ns();
    event->bytes = copied;
    event->sport = bpf_ntohs(sport);
    event->direction = INBOUND;

    bpf_probe_read_kernel(&event->dport, sizeof(event->dport),
                          &sk->__sk_common.skc_num);
    bpf_probe_read_kernel(&event->saddr, sizeof(event->saddr),
                          &sk->__sk_common.skc_daddr);
    bpf_probe_read_kernel(&event->daddr, sizeof(event->daddr),
                          &sk->__sk_common.skc_rcv_saddr);

    bpf_ringbuf_submit(event, 0);
    return 0;
}

// Track TCP retransmissions
SEC("tracepoint/tcp/tcp_retransmit_skb")
int trace_tcp_retrans(struct trace_event_raw_tcp_event_sk_skb *ctx) {
    struct tcp_retrans_event *event;
    __u16 sport = ctx->sport;
    __u16 dport = ctx->dport;

    // Filter for Kafka ports
    if (!is_kafka_port(sport) && !is_kafka_port(dport))
        return 0;

    // Allocate event
    event = bpf_ringbuf_reserve(&tcp_events, sizeof(*event), 0);
    if (!event)
        return 0;

    // Populate retransmission event
    event->timestamp = bpf_ktime_get_ns();
    event->saddr = ctx->saddr;
    event->daddr = ctx->daddr;
    event->sport = sport;
    event->dport = dport;
    event->state = ctx->state;

    bpf_ringbuf_submit(event, 0);

    // Increment retransmission counter for this port
    __u64 *count = bpf_map_lookup_elem(&retrans_counts, &dport);
    if (count) {
        __sync_fetch_and_add(count, 1);
    } else {
        __u64 initial = 1;
        bpf_map_update_elem(&retrans_counts, &dport, &initial, BPF_ANY);
    }

    return 0;
}

// Monitor TCP congestion window
SEC("kprobe/tcp_cong_control")
int trace_congestion(struct pt_regs *ctx) {
    struct sock *sk;
    struct tcp_sock *tp;
    struct congestion_event *event;
    __u16 dport;

    sk = (struct sock *)PT_REGS_PARM1(ctx);
    tp = (struct tcp_sock *)sk;

    // Read port
    bpf_probe_read_kernel(&dport, sizeof(dport), &sk->__sk_common.skc_dport);

    // Filter for Kafka ports
    if (!is_kafka_port(dport))
        return 0;

    // Allocate event
    event = bpf_ringbuf_reserve(&congestion_events, sizeof(*event), 0);
    if (!event)
        return 0;

    // Populate congestion metrics
    event->timestamp = bpf_ktime_get_ns();
    event->port = bpf_ntohs(dport);

    bpf_probe_read_kernel(&event->snd_cwnd, sizeof(event->snd_cwnd), &tp->snd_cwnd);
    bpf_probe_read_kernel(&event->snd_ssthresh, sizeof(event->snd_ssthresh), &tp->snd_ssthresh);
    bpf_probe_read_kernel(&event->srtt_us, sizeof(event->srtt_us), &tp->srtt_us);
    event->srtt_us >>= 3;  // Convert to microseconds
    bpf_probe_read_kernel(&event->packets_out, sizeof(event->packets_out), &tp->packets_out);

    bpf_ringbuf_submit(event, 0);
    return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
