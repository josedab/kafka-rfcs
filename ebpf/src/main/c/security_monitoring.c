// SPDX-License-Identifier: GPL-2.0 OR BSD-3-Clause
/* Copyright (c) Apache Software Foundation */

#include <linux/bpf.h>
#include <linux/ptrace.h>
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>

#define TASK_COMM_LEN 16
#define PATH_MAX 256
#define DETAILS_MAX 512

// Security event types
enum security_event_type {
    SUSPICIOUS_FILE_ACCESS = 0,
    SUSPICIOUS_SYSCALL = 1,
    PRIVILEGE_ESCALATION = 2,
    NETWORK_ANOMALY = 3
};

// Security event
struct security_event {
    __u64 timestamp;
    __u32 pid;
    __u32 uid;
    __u32 event_type;
    __u32 syscall_id;
    char comm[TASK_COMM_LEN];
    char details[DETAILS_MAX];
};

// File access event
struct file_access_event {
    __u64 timestamp;
    __u32 pid;
    __u32 flags;
    char filename[PATH_MAX];
    char comm[TASK_COMM_LEN];
};

// Syscall event
struct syscall_event {
    __u64 timestamp;
    __u32 pid;
    __u32 syscall_id;
    __u64 args[6];
};

// Define BPF maps
struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} security_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} file_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_RINGBUF);
    __uint(max_entries, 256 * 1024);
} syscall_events SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 1024);
    __type(key, __u32);
    __type(value, __u8);
} kafka_pids SEC(".maps");

struct {
    __uint(type, BPF_MAP_TYPE_HASH);
    __uint(max_entries, 256);
    __type(key, __u32);
    __type(value, __u8);
} suspicious_syscalls SEC(".maps");

// Helper to check if PID is a Kafka process
static __always_inline bool is_kafka_pid(__u32 pid) {
    __u8 *is_kafka = bpf_map_lookup_elem(&kafka_pids, &pid);
    return is_kafka && *is_kafka == 1;
}

// Helper to check if syscall is suspicious
static __always_inline bool is_suspicious_syscall(__u32 syscall_id) {
    __u8 *suspicious = bpf_map_lookup_elem(&suspicious_syscalls, &syscall_id);
    return suspicious && *suspicious == 1;
}

// Helper to check if filename is suspicious
static __always_inline bool is_suspicious_filename(const char *filename) {
    char buf[64];
    bpf_probe_read_kernel_str(buf, sizeof(buf), filename);

    // Check for common suspicious patterns
    // Note: In real implementation, use more sophisticated pattern matching
    if (buf[0] == '/' && buf[1] == 'e' && buf[2] == 't' && buf[3] == 'c' && buf[4] == '/')
        return true;  // /etc/ access

    if (buf[0] == '/' && buf[1] == 'p' && buf[2] == 'r' && buf[3] == 'o' && buf[4] == 'c' && buf[5] == '/')
        return true;  // /proc/ access

    // Check for path traversal
    for (int i = 0; i < 62; i++) {
        if (buf[i] == '.' && buf[i+1] == '.')
            return true;
    }

    return false;
}

// Monitor file open operations
SEC("kprobe/do_sys_open")
int trace_file_open(struct pt_regs *ctx) {
    __u32 pid = bpf_get_current_pid_tgid() >> 32;
    char *filename;
    struct file_access_event *event;

    // Only monitor Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    filename = (char *)PT_REGS_PARM2(ctx);

    // Check if filename is suspicious
    if (!is_suspicious_filename(filename))
        return 0;

    // Allocate event
    event = bpf_ringbuf_reserve(&file_events, sizeof(*event), 0);
    if (!event)
        return 0;

    // Populate event
    event->timestamp = bpf_ktime_get_ns();
    event->pid = pid;
    event->flags = PT_REGS_PARM3(ctx);
    bpf_probe_read_kernel_str(event->filename, sizeof(event->filename), filename);
    bpf_get_current_comm(&event->comm, sizeof(event->comm));

    bpf_ringbuf_submit(event, 0);

    // Also create a security event
    struct security_event *sec_event;
    sec_event = bpf_ringbuf_reserve(&security_events, sizeof(*sec_event), 0);
    if (sec_event) {
        sec_event->timestamp = bpf_ktime_get_ns();
        sec_event->pid = pid;
        sec_event->uid = bpf_get_current_uid_gid() & 0xFFFFFFFF;
        sec_event->event_type = SUSPICIOUS_FILE_ACCESS;
        bpf_get_current_comm(&sec_event->comm, sizeof(sec_event->comm));
        bpf_probe_read_kernel_str(sec_event->details, sizeof(sec_event->details), filename);
        bpf_ringbuf_submit(sec_event, 0);
    }

    return 0;
}

// Monitor system calls
SEC("raw_tracepoint/sys_enter")
int trace_syscall(struct bpf_raw_tracepoint_args *ctx) {
    __u32 pid = bpf_get_current_pid_tgid() >> 32;
    __u32 syscall_id;
    struct syscall_event *event;

    // Only monitor Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    syscall_id = ctx->args[1];

    // Only track suspicious syscalls
    if (!is_suspicious_syscall(syscall_id))
        return 0;

    // Allocate event
    event = bpf_ringbuf_reserve(&syscall_events, sizeof(*event), 0);
    if (!event)
        return 0;

    // Populate event
    event->timestamp = bpf_ktime_get_ns();
    event->pid = pid;
    event->syscall_id = syscall_id;

    // Capture syscall arguments
    struct pt_regs *regs = (struct pt_regs *)ctx->args[0];
    event->args[0] = PT_REGS_PARM1(regs);
    event->args[1] = PT_REGS_PARM2(regs);
    event->args[2] = PT_REGS_PARM3(regs);
    event->args[3] = PT_REGS_PARM4(regs);
    event->args[4] = PT_REGS_PARM5(regs);
    event->args[5] = PT_REGS_PARM6(regs);

    bpf_ringbuf_submit(event, 0);

    // Also create a security event
    struct security_event *sec_event;
    sec_event = bpf_ringbuf_reserve(&security_events, sizeof(*sec_event), 0);
    if (sec_event) {
        sec_event->timestamp = bpf_ktime_get_ns();
        sec_event->pid = pid;
        sec_event->uid = bpf_get_current_uid_gid() & 0xFFFFFFFF;
        sec_event->event_type = SUSPICIOUS_SYSCALL;
        sec_event->syscall_id = syscall_id;
        bpf_get_current_comm(&sec_event->comm, sizeof(sec_event->comm));
        bpf_ringbuf_submit(sec_event, 0);
    }

    return 0;
}

// Monitor privilege escalation attempts
SEC("kprobe/commit_creds")
int trace_privilege_escalation(struct pt_regs *ctx) {
    __u32 pid = bpf_get_current_pid_tgid() >> 32;
    __u32 old_uid, new_uid;
    struct security_event *event;

    // Only monitor Kafka processes
    if (!is_kafka_pid(pid))
        return 0;

    old_uid = bpf_get_current_uid_gid() & 0xFFFFFFFF;

    // Check if credentials are being changed to root
    struct cred *new_cred = (struct cred *)PT_REGS_PARM1(ctx);
    bpf_probe_read_kernel(&new_uid, sizeof(new_uid), &new_cred->uid.val);

    // Alert if changing to root
    if (new_uid == 0 && old_uid != 0) {
        event = bpf_ringbuf_reserve(&security_events, sizeof(*event), 0);
        if (event) {
            event->timestamp = bpf_ktime_get_ns();
            event->pid = pid;
            event->uid = old_uid;
            event->event_type = PRIVILEGE_ESCALATION;
            bpf_get_current_comm(&event->comm, sizeof(event->comm));
            __builtin_memcpy(event->details, "Privilege escalation to root detected", 40);
            bpf_ringbuf_submit(event, 0);
        }
    }

    return 0;
}

char LICENSE[] SEC("license") = "Dual BSD/GPL";
