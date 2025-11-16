// SPDX-License-Identifier: GPL-2.0 OR BSD-3-Clause
/* Copyright (c) Apache Software Foundation */

#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

#define TASK_COMM_LEN 16
#define MAX_REQUEST_ID_LEN 64

// Request processing stages
enum request_stage {
    STAGE_RECEIVED = 0,
    STAGE_QUEUED = 1,
    STAGE_PROCESSING = 2,
    STAGE_LOG_APPEND = 3,
    STAGE_REPLICATION = 4,
    STAGE_RESPONSE = 5,
    STAGE_COMPLETED = 6
};

// Kafka request event structure
struct kafka_request_event {
    __u64 timestamp;
    __u64 request_id;
    __u32 api_key;
    __u32 api_version;
    __u32 cpu;
    __u32 pid;
    char comm[TASK_COMM_LEN];
};

// Request state for flow tracking
struct request_state {
    __u64 start_time;
    __u64 last_transition;
    __u32 current_stage;
    __u32 pid;
};

// Stage timing event
struct stage_event {
    __u64 request_id;
    __u64 duration_ns;
    __u32 stage;
    __u32 cpu;
};

// Define BPF maps
struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} request_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 10240);
    __type(key, __u64);
    __type(value, struct request_state);
} request_states SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} stage_events SEC(".maps");

// Trace Kafka request entry point
SEC("uprobe/kafka_process_request")
int trace_kafka_request(struct pt_regs *ctx) {
    struct kafka_request_event *event;
    __u64 request_id;
    __u32 api_key;

    // Extract request details from function parameters
    // These would be adjusted based on actual JVM function signatures
    request_id = PT_REGS_PARM1(ctx);
    api_key = PT_REGS_PARM2(ctx);

    // Allocate event in ring buffer
    event = bpf_ringbuf_reserve(&request_events, sizeof(*event), 0);
    if (!event)
        return 0;

    // Populate event
    event->timestamp = bpf_ktime_get_ns();
    event->request_id = request_id;
    event->api_key = api_key;
    event->api_version = PT_REGS_PARM3(ctx);
    event->cpu = bpf_get_smp_processor_id();
    event->pid = bpf_get_current_pid_tgid() >> 32;
    bpf_get_current_comm(&event->comm, sizeof(event->comm));

    // Submit event
    bpf_ringbuf_submit(event, 0);

    return 0;
}

// Track request flow through different stages
SEC("uprobe/kafka_request_handler")
int trace_request_flow(struct pt_regs *ctx) {
    __u64 request_id = PT_REGS_PARM1(ctx);
    struct request_state *state;
    struct stage_event *stage_evt;
    __u64 now = bpf_ktime_get_ns();

    // Look up request state
    state = bpf_map_lookup_elem(&request_states, &request_id);

    if (!state) {
        // First time seeing this request - create new state
        struct request_state new_state = {
            .start_time = now,
            .last_transition = now,
            .current_stage = STAGE_RECEIVED,
            .pid = bpf_get_current_pid_tgid() >> 32,
        };
        bpf_map_update_elem(&request_states, &request_id, &new_state, BPF_ANY);
    } else {
        // Calculate stage duration
        __u64 stage_duration = now - state->last_transition;

        // Record stage timing
        stage_evt = bpf_ringbuf_reserve(&stage_events, sizeof(*stage_evt), 0);
        if (stage_evt) {
            stage_evt->request_id = request_id;
            stage_evt->stage = state->current_stage;
            stage_evt->duration_ns = stage_duration;
            stage_evt->cpu = bpf_get_smp_processor_id();
            bpf_ringbuf_submit(stage_evt, 0);
        }

        // Advance to next stage
        state->current_stage++;
        state->last_transition = now;
        bpf_map_update_elem(&request_states, &request_id, state, BPF_EXIST);
    }

    return 0;
}

// Cleanup completed requests
SEC("uprobe/kafka_request_complete")
int trace_request_complete(struct pt_regs *ctx) {
    __u64 request_id = PT_REGS_PARM1(ctx);

    // Remove request from tracking map
    bpf_map_delete_elem(&request_states, &request_id);

    return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
