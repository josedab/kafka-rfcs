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
package org.apache.kafka.ebpf;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;

/**
 * Configuration for eBPF tracing.
 */
public class EBPFConfig {
    // Configuration keys
    public static final String EBPF_ENABLED = "ebpf.enabled";
    public static final String EBPF_PROGRAMS_PATH = "ebpf.programs.path";
    public static final String EBPF_PROBE_REQUEST_ENABLED = "ebpf.probes.request.enabled";
    public static final String EBPF_PROBE_NETWORK_ENABLED = "ebpf.probes.network.enabled";
    public static final String EBPF_PROBE_STORAGE_ENABLED = "ebpf.probes.storage.enabled";
    public static final String EBPF_PROBE_CPU_ENABLED = "ebpf.probes.cpu.enabled";
    public static final String EBPF_PROBE_MEMORY_ENABLED = "ebpf.probes.memory.enabled";

    public static final String EBPF_PROFILING_ENABLED = "ebpf.profiling.enabled";
    public static final String EBPF_PROFILING_FREQUENCY_HZ = "ebpf.profiling.frequency.hz";
    public static final String EBPF_PROFILING_STACK_DEPTH = "ebpf.profiling.stack.depth";

    public static final String EBPF_TRACE_SAMPLE_RATE = "ebpf.trace.sample.rate";
    public static final String EBPF_TRACE_SLOW_THRESHOLD_MS = "ebpf.trace.slow.threshold.ms";
    public static final String EBPF_TRACE_BUFFER_SIZE_MB = "ebpf.trace.buffer.size.mb";

    public static final String EBPF_NETWORK_CAPTURE_PAYLOAD = "ebpf.network.capture.payload";
    public static final String EBPF_NETWORK_TRACK_RETRANS = "ebpf.network.track.retrans";
    public static final String EBPF_NETWORK_TRACK_CONGESTION = "ebpf.network.track.congestion";

    public static final String EBPF_SECURITY_ENABLED = "ebpf.security.enabled";
    public static final String EBPF_SECURITY_SUSPICIOUS_SYSCALLS = "ebpf.security.suspicious.syscalls";
    public static final String EBPF_SECURITY_ALERT_COMMAND = "ebpf.security.alert.command";

    public static final String EBPF_EXPORT_FORMAT = "ebpf.export.format";
    public static final String EBPF_EXPORT_ENDPOINT = "ebpf.export.endpoint";
    public static final String EBPF_EXPORT_INTERVAL_SECONDS = "ebpf.export.interval.seconds";

    // Default values
    private static final String DEFAULT_PROGRAMS_PATH = "/opt/kafka/ebpf/";
    private static final int DEFAULT_PROFILING_FREQUENCY = 99;
    private static final int DEFAULT_STACK_DEPTH = 127;
    private static final double DEFAULT_SAMPLE_RATE = 0.01;
    private static final int DEFAULT_SLOW_THRESHOLD_MS = 100;
    private static final int DEFAULT_BUFFER_SIZE_MB = 128;
    private static final int DEFAULT_EXPORT_INTERVAL = 10;

    private final boolean enabled;
    private final Path programsPath;
    private final boolean requestProbesEnabled;
    private final boolean networkProbesEnabled;
    private final boolean storageProbesEnabled;
    private final boolean cpuProbesEnabled;
    private final boolean memoryProbesEnabled;

    private final boolean profilingEnabled;
    private final int profilingFrequencyHz;
    private final int stackDepth;

    private final double traceSampleRate;
    private final int slowThresholdMs;
    private final int bufferSizeMb;

    private final boolean capturePayload;
    private final boolean trackRetransmissions;
    private final boolean trackCongestion;

    private final boolean securityEnabled;
    private final String suspiciousSyscalls;
    private final String alertCommand;

    private final String exportFormat;
    private final String exportEndpoint;
    private final int exportIntervalSeconds;

    public EBPFConfig(Properties properties) {
        this.enabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_ENABLED, "false"));
        this.programsPath = Paths.get(
            properties.getProperty(EBPF_PROGRAMS_PATH, DEFAULT_PROGRAMS_PATH));

        this.requestProbesEnabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_PROBE_REQUEST_ENABLED, "true"));
        this.networkProbesEnabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_PROBE_NETWORK_ENABLED, "true"));
        this.storageProbesEnabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_PROBE_STORAGE_ENABLED, "true"));
        this.cpuProbesEnabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_PROBE_CPU_ENABLED, "false"));
        this.memoryProbesEnabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_PROBE_MEMORY_ENABLED, "false"));

        this.profilingEnabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_PROFILING_ENABLED, "true"));
        this.profilingFrequencyHz = Integer.parseInt(
            properties.getProperty(EBPF_PROFILING_FREQUENCY_HZ,
                String.valueOf(DEFAULT_PROFILING_FREQUENCY)));
        this.stackDepth = Integer.parseInt(
            properties.getProperty(EBPF_PROFILING_STACK_DEPTH,
                String.valueOf(DEFAULT_STACK_DEPTH)));

        this.traceSampleRate = Double.parseDouble(
            properties.getProperty(EBPF_TRACE_SAMPLE_RATE,
                String.valueOf(DEFAULT_SAMPLE_RATE)));
        this.slowThresholdMs = Integer.parseInt(
            properties.getProperty(EBPF_TRACE_SLOW_THRESHOLD_MS,
                String.valueOf(DEFAULT_SLOW_THRESHOLD_MS)));
        this.bufferSizeMb = Integer.parseInt(
            properties.getProperty(EBPF_TRACE_BUFFER_SIZE_MB,
                String.valueOf(DEFAULT_BUFFER_SIZE_MB)));

        this.capturePayload = Boolean.parseBoolean(
            properties.getProperty(EBPF_NETWORK_CAPTURE_PAYLOAD, "false"));
        this.trackRetransmissions = Boolean.parseBoolean(
            properties.getProperty(EBPF_NETWORK_TRACK_RETRANS, "true"));
        this.trackCongestion = Boolean.parseBoolean(
            properties.getProperty(EBPF_NETWORK_TRACK_CONGESTION, "true"));

        this.securityEnabled = Boolean.parseBoolean(
            properties.getProperty(EBPF_SECURITY_ENABLED, "false"));
        this.suspiciousSyscalls = properties.getProperty(
            EBPF_SECURITY_SUSPICIOUS_SYSCALLS, "execve,ptrace,setuid");
        this.alertCommand = properties.getProperty(
            EBPF_SECURITY_ALERT_COMMAND, "");

        this.exportFormat = properties.getProperty(EBPF_EXPORT_FORMAT, "json");
        this.exportEndpoint = properties.getProperty(
            EBPF_EXPORT_ENDPOINT, "http://localhost:9090/metrics");
        this.exportIntervalSeconds = Integer.parseInt(
            properties.getProperty(EBPF_EXPORT_INTERVAL_SECONDS,
                String.valueOf(DEFAULT_EXPORT_INTERVAL)));
    }

    public boolean isEnabled() {
        return enabled;
    }

    public Path getProgramsPath() {
        return programsPath;
    }

    public boolean isRequestProbesEnabled() {
        return requestProbesEnabled;
    }

    public boolean isNetworkProbesEnabled() {
        return networkProbesEnabled;
    }

    public boolean isStorageProbesEnabled() {
        return storageProbesEnabled;
    }

    public boolean isCpuProbesEnabled() {
        return cpuProbesEnabled;
    }

    public boolean isMemoryProbesEnabled() {
        return memoryProbesEnabled;
    }

    public boolean isProfilingEnabled() {
        return profilingEnabled;
    }

    public int getProfilingFrequencyHz() {
        return profilingFrequencyHz;
    }

    public int getStackDepth() {
        return stackDepth;
    }

    public double getTraceSampleRate() {
        return traceSampleRate;
    }

    public int getSlowThresholdMs() {
        return slowThresholdMs;
    }

    public int getBufferSizeMb() {
        return bufferSizeMb;
    }

    public boolean isCapturePayload() {
        return capturePayload;
    }

    public boolean isTrackRetransmissions() {
        return trackRetransmissions;
    }

    public boolean isTrackCongestion() {
        return trackCongestion;
    }

    public boolean isSecurityEnabled() {
        return securityEnabled;
    }

    public String getSuspiciousSyscalls() {
        return suspiciousSyscalls;
    }

    public String getAlertCommand() {
        return alertCommand;
    }

    public String getExportFormat() {
        return exportFormat;
    }

    public String getExportEndpoint() {
        return exportEndpoint;
    }

    public int getExportIntervalSeconds() {
        return exportIntervalSeconds;
    }
}
