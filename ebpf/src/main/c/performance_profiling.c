// SPDX-License-Identifier: GPL-2.0 OR BSD-3-Clause
/* Copyright (c) Apache Software Foundation */

#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

#define TASK_COMM_LEN 16
#define PERF_MAX_STACK_DEPTH 127

// Stack trace event
struct stacktrace_event {
    __u64 timestamp;
    __u32 pid;
    __u32 cpu;
    __s32 kernel_stack_id;
    __s32 user_stack_id;
};

// Off-CPU event
struct off_cpu_event {
    __u64 timestamp;
    __u64 duration_ns;
    __u32 pid;
    __u32 cpu;
    __u64 state;
    char comm[TASK_COMM_LEN];
};

// On-CPU timing
struct on_cpu_event {
    __u64 timestamp;
    __u64 duration_ns;
    __u32 pid;
    __u32 cpu;
};

// Define BPF maps
struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 512 * 1024);
} stacktrace_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} off_cpu_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} on_cpu_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_STACK_TRACE);
    __uint(max_entries, 10240);
    __uint(key_size, sizeof(__u32));
    __uint(value_size, PERF_MAX_STACK_DEPTH * sizeof(__u64));
} stack_traces SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 1024);
    __type(key, __u32);
    __type(value, __u64);
} off_cpu_start SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 1024);
    __type(key, __u32);
    __type(value, __u64);
} on_cpu_start SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 1024);
    __type(key, __u32);
    __type(value, __u8);
} kafka_pids SEC(".maps");

// Helper to check if PID is a Kafka process
static __always_inline bool is_kafka_pid(__u32 pid) {
    __u8 *is_kafka = bpf_map_lookup_elem(&kafka_pids, &pid);
    return is_kafka && *is_kafka == 1;
}

// CPU profiling via sampling
SEC("perf_event")
int profile_cpu(struct bpf_perf_event_data *ctx) {
    __u64 id = bpf_get_current_pid_tgid();
    __u32 pid = id >> 32;
    struct stacktrace_event *event;

    // Only profile Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    // Allocate event
    event = bpf_ringbuf_reserve(&stacktrace_events, sizeof(*event), 0);
    if (!event)
        return 0;

    // Populate event
    event->timestamp = bpf_ktime_get_ns();
    event->pid = pid;
    event->cpu = bpf_get_smp_processor_id();

    // Capture kernel and user stack traces
    event->kernel_stack_id = bpf_get_stackid(ctx, &stack_traces,
                                              BPF_F_REUSE_STACKID);
    event->user_stack_id = bpf_get_stackid(ctx, &stack_traces,
                                            BPF_F_REUSE_STACKID | BPF_F_USER_STACK);

    bpf_ringbuf_submit(event, 0);
    return 0;
}

// Track when thread goes off CPU
SEC("kprobe/finish_task_switch")
int trace_off_cpu_start(struct pt_regs *ctx) {
    struct task_struct *prev = (struct task_struct *)PT_REGS_PARM1(ctx);
    __u32 pid;
    __u64 ts;

    bpf_probe_read_kernel(&pid, sizeof(pid), &prev->pid);

    // Only track Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    ts = bpf_ktime_get_ns();
    bpf_map_update_elem(&off_cpu_start, &pid, &ts, BPF_ANY);

    return 0;
}

// Track when thread comes back on CPU
SEC("kprobe/wake_up_new_task")
int trace_off_cpu_end(struct pt_regs *ctx) {
    struct task_struct *task = (struct task_struct *)PT_REGS_PARM1(ctx);
    __u32 pid;
    __u64 *start_ts, now, delta;
    struct off_cpu_event *event;

    bpf_probe_read_kernel(&pid, sizeof(pid), &task->pid);

    // Only track Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    start_ts = bpf_map_lookup_elem(&off_cpu_start, &pid);
    if (!start_ts)
        return 0;

    now = bpf_ktime_get_ns();
    delta = now - *start_ts;

    // Only record if off-CPU time was significant (> 1ms)
    if (delta < 1000000)
        goto cleanup;

    // Allocate event
    event = bpf_ringbuf_reserve(&off_cpu_events, sizeof(*event), 0);
    if (!event)
        goto cleanup;

    // Populate event
    event->timestamp = now;
    event->duration_ns = delta;
    event->pid = pid;
    event->cpu = bpf_get_smp_processor_id();
    bpf_probe_read_kernel(&event->state, sizeof(event->state), &task->__state);
    bpf_probe_read_kernel_str(&event->comm, sizeof(event->comm), &task->comm);

    bpf_ringbuf_submit(event, 0);

cleanup:
    bpf_map_delete_elem(&off_cpu_start, &pid);
    return 0;
}

// Track on-CPU time
SEC("kprobe/finish_task_switch")
int trace_on_cpu(struct pt_regs *ctx) {
    struct task_struct *next = (struct task_struct *)PT_REGS_PARM2(ctx);
    __u32 pid;
    __u64 ts;

    bpf_probe_read_kernel(&pid, sizeof(pid), &next->pid);

    // Only track Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    ts = bpf_ktime_get_ns();
    bpf_map_update_elem(&on_cpu_start, &pid, &ts, BPF_ANY);

    return 0;
}

// Record on-CPU duration when switching away
SEC("kretprobe/finish_task_switch")
int trace_on_cpu_end(struct pt_regs *ctx) {
    __u64 id = bpf_get_current_pid_tgid();
    __u32 pid = id >> 32;
    __u64 *start_ts, now, delta;
    struct on_cpu_event *event;

    // Only track Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    start_ts = bpf_map_lookup_elem(&on_cpu_start, &pid);
    if (!start_ts)
        return 0;

    now = bpf_ktime_get_ns();
    delta = now - *start_ts;

    // Allocate event
    event = bpf_ringbuf_reserve(&on_cpu_events, sizeof(*event), 0);
    if (!event)
        goto cleanup;

    // Populate event
    event->timestamp = now;
    event->duration_ns = delta;
    event->pid = pid;
    event->cpu = bpf_get_smp_processor_id();

    bpf_ringbuf_submit(event, 0);

cleanup:
    bpf_map_delete_elem(&on_cpu_start, &pid);
    return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
