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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * A collection of probe points that together form a tracing profile.
 */
public class TraceProfile {
    private final String name;
    private final String description;
    private final List<ProbePoint> probes;

    public TraceProfile(String name, String description, List<ProbePoint> probes) {
        this.name = name;
        this.description = description;
        this.probes = Collections.unmodifiableList(new ArrayList<>(probes));
    }

    public String getName() {
        return name;
    }

    public String getDescription() {
        return description;
    }

    public List<ProbePoint> getProbes() {
        return probes;
    }

    /**
     * Create a default profile for Kafka request tracing.
     */
    public static TraceProfile createRequestTracingProfile() {
        List<ProbePoint> probes = new ArrayList<>();

        // Request tracing probes
        probes.add(ProbePoint.builder()
            .type(ProbeType.KPROBE)
            .programFile("request_tracing.o")
            .kernelFunction("tcp_sendmsg")
            .build());

        probes.add(ProbePoint.builder()
            .type(ProbeType.KPROBE)
            .programFile("request_tracing.o")
            .kernelFunction("tcp_cleanup_rbuf")
            .build());

        return new TraceProfile(
            "request-tracing",
            "Basic request tracing profile",
            probes
        );
    }

    /**
     * Create a profile for network monitoring.
     */
    public static TraceProfile createNetworkMonitoringProfile() {
        List<ProbePoint> probes = new ArrayList<>();

        // Network monitoring probes
        probes.add(ProbePoint.builder()
            .type(ProbeType.KPROBE)
            .programFile("network_monitoring.o")
            .kernelFunction("tcp_sendmsg")
            .build());

        probes.add(ProbePoint.builder()
            .type(ProbeType.TRACEPOINT)
            .programFile("network_monitoring.o")
            .category("tcp")
            .name("tcp_retransmit_skb")
            .build());

        return new TraceProfile(
            "network-monitoring",
            "Network monitoring and diagnostics",
            probes
        );
    }

    /**
     * Create a profile for performance profiling.
     */
    public static TraceProfile createPerformanceProfilingProfile() {
        List<ProbePoint> probes = new ArrayList<>();

        // CPU profiling
        probes.add(ProbePoint.builder()
            .type(ProbeType.PERF_EVENT)
            .programFile("performance_profiling.o")
            .perfType(0) // PERF_TYPE_SOFTWARE
            .perfConfig(0) // PERF_COUNT_SW_CPU_CLOCK
            .samplePeriod(1000000) // Sample every 1ms
            .build());

        // Off-CPU tracking
        probes.add(ProbePoint.builder()
            .type(ProbeType.KPROBE)
            .programFile("performance_profiling.o")
            .kernelFunction("finish_task_switch")
            .build());

        return new TraceProfile(
            "performance-profiling",
            "CPU and performance profiling",
            probes
        );
    }

    /**
     * Create a comprehensive profile with all monitoring capabilities.
     */
    public static TraceProfile createComprehensiveProfile() {
        List<ProbePoint> probes = new ArrayList<>();

        // Add all probes from other profiles
        probes.addAll(createRequestTracingProfile().getProbes());
        probes.addAll(createNetworkMonitoringProfile().getProbes());
        probes.addAll(createPerformanceProfilingProfile().getProbes());

        return new TraceProfile(
            "comprehensive",
            "Full observability with all monitoring capabilities",
            probes
        );
    }
}
