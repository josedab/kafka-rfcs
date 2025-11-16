/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.ebpf.probes;

/**
 * Types of eBPF probes that can be attached.
 */
public enum ProbeType {
    /**
     * User-space probe - attaches to user-space functions.
     */
    UPROBE,

    /**
     * User-space return probe - triggers when user-space function returns.
     */
    URETPROBE,

    /**
     * Kernel probe - attaches to kernel functions.
     */
    KPROBE,

    /**
     * Kernel return probe - triggers when kernel function returns.
     */
    KRETPROBE,

    /**
     * Tracepoint - attaches to static kernel tracepoints.
     */
    TRACEPOINT,

    /**
     * Raw tracepoint - attaches to raw kernel tracepoints (lower overhead).
     */
    RAW_TRACEPOINT,

    /**
     * XDP (eXpress Data Path) - attaches to network interface.
     */
    XDP,

    /**
     * Traffic control - attaches to TC hooks.
     */
    TC,

    /**
     * Perf event - samples CPU performance events.
     */
    PERF_EVENT
}
