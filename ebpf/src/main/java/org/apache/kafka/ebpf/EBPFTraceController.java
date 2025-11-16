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

import org.apache.kafka.ebpf.events.*;
import org.apache.kafka.ebpf.probes.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

/**
 * Main controller for managing eBPF tracing programs.
 *
 * This controller handles the lifecycle of eBPF programs, including loading,
 * attaching, and detaching probes. It also manages event collection and
 * distribution to registered handlers.
 */
public class EBPFTraceController implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(EBPFTraceController.class);

    private final EBPFConfig config;
    private final Map<ProbeType, BPFProgram> programs;
    private final ExecutorService eventProcessorExecutor;
    private final List<EventBuffer> eventBuffers;
    private final Map<Class<?>, List<Consumer<?>>> eventHandlers;
    private volatile boolean running;

    public EBPFTraceController(EBPFConfig config) {
        this.config = config;
        this.programs = new ConcurrentHashMap<>();
        this.eventBuffers = new CopyOnWriteArrayList<>();
        this.eventHandlers = new ConcurrentHashMap<>();
        this.eventProcessorExecutor = Executors.newCachedThreadPool(
            r -> {
                Thread t = new Thread(r, "ebpf-event-processor");
                t.setDaemon(true);
                return t;
            }
        );
        this.running = false;
    }

    /**
     * Enable tracing with the specified profile.
     *
     * @param profile The tracing profile to use
     * @throws IOException if eBPF programs cannot be loaded
     */
    public void enableTracing(TraceProfile profile) throws IOException {
        if (!config.isEnabled()) {
            log.info("eBPF tracing is disabled in configuration");
            return;
        }

        log.info("Enabling eBPF tracing with profile: {}", profile.getName());

        try {
            // Load and attach eBPF programs for each probe
            for (ProbePoint probe : profile.getProbes()) {
                loadAndAttachProbe(probe);
            }

            // Start event collection
            running = true;
            startEventProcessors();

            log.info("eBPF tracing enabled successfully");
        } catch (Exception e) {
            log.error("Failed to enable eBPF tracing", e);
            cleanup();
            throw new IOException("Failed to enable eBPF tracing", e);
        }
    }

    /**
     * Disable tracing and cleanup resources.
     */
    public void disableTracing() {
        log.info("Disabling eBPF tracing");
        running = false;
        cleanup();
        log.info("eBPF tracing disabled");
    }

    /**
     * Register a handler for specific event types.
     *
     * @param eventClass The event class to handle
     * @param handler The handler function
     * @param <T> The event type
     */
    public <T> void registerEventHandler(Class<T> eventClass, Consumer<T> handler) {
        eventHandlers.computeIfAbsent(eventClass, k -> new ArrayList<>()).add(handler);
    }

    /**
     * Get current metrics from all active probes.
     *
     * @return Map of metric name to value
     */
    public Map<String, Number> getMetrics() {
        Map<String, Number> metrics = new HashMap<>();

        for (Map.Entry<ProbeType, BPFProgram> entry : programs.entrySet()) {
            try {
                Map<String, Number> probeMetrics = entry.getValue().getMetrics();
                probeMetrics.forEach((key, value) ->
                    metrics.put(entry.getKey().name() + "." + key, value)
                );
            } catch (Exception e) {
                log.warn("Failed to get metrics from probe: {}", entry.getKey(), e);
            }
        }

        return metrics;
    }

    /**
     * Check if tracing is currently active.
     *
     * @return true if tracing is active
     */
    public boolean isActive() {
        return running;
    }

    private void loadAndAttachProbe(ProbePoint probe) throws IOException {
        log.debug("Loading eBPF program for probe: {}", probe);

        // Load the eBPF program from file
        Path programPath = config.getProgramsPath().resolve(probe.getProgramFile());
        BPFProgram program = BPFProgram.load(programPath);

        // Attach the probe based on type
        switch (probe.getType()) {
            case UPROBE:
                program.attachUprobe(
                    getCurrentPid(),
                    probe.getSymbol(),
                    probe.getOffset()
                );
                break;

            case URETPROBE:
                program.attachUretprobe(
                    getCurrentPid(),
                    probe.getSymbol(),
                    probe.getOffset()
                );
                break;

            case KPROBE:
                program.attachKprobe(probe.getKernelFunction());
                break;

            case KRETPROBE:
                program.attachKretprobe(probe.getKernelFunction());
                break;

            case TRACEPOINT:
                program.attachTracepoint(
                    probe.getCategory(),
                    probe.getName()
                );
                break;

            case RAW_TRACEPOINT:
                program.attachRawTracepoint(probe.getName());
                break;

            case PERF_EVENT:
                program.attachPerfEvent(
                    probe.getPerfType(),
                    probe.getPerfConfig(),
                    probe.getSamplePeriod()
                );
                break;

            default:
                throw new IllegalArgumentException("Unsupported probe type: " + probe.getType());
        }

        programs.put(probe.getType(), program);
        log.info("Successfully attached probe: {}", probe);
    }

    private void startEventProcessors() {
        for (BPFProgram program : programs.values()) {
            // Get ring buffers from the program
            List<String> ringBufferNames = program.getRingBufferNames();

            for (String bufferName : ringBufferNames) {
                EventBuffer buffer = new EventBuffer(program, bufferName);
                eventBuffers.add(buffer);

                // Start processing events from this buffer
                eventProcessorExecutor.submit(() -> processEvents(buffer));
            }
        }
    }

    private void processEvents(EventBuffer buffer) {
        Thread.currentThread().setName("ebpf-event-" + buffer.getName());

        while (running) {
            try {
                // Poll for events (blocking with timeout)
                List<byte[]> events = buffer.poll(1000);

                for (byte[] eventData : events) {
                    processEvent(eventData);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                log.error("Error processing events from buffer: {}", buffer.getName(), e);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void processEvent(byte[] eventData) {
        try {
            // Parse the event (simple implementation - would need proper deserialization)
            Object event = parseEvent(eventData);

            // Dispatch to registered handlers
            List<Consumer<?>> handlers = eventHandlers.get(event.getClass());
            if (handlers != null) {
                for (Consumer handler : handlers) {
                    try {
                        handler.accept(event);
                    } catch (Exception e) {
                        log.error("Error in event handler", e);
                    }
                }
            }
        } catch (Exception e) {
            log.error("Failed to process event", e);
        }
    }

    private Object parseEvent(byte[] data) {
        // This is a simplified version - real implementation would use
        // proper serialization (e.g., using BTF for eBPF structure definitions)
        // For now, return a generic event
        return new GenericEvent(data);
    }

    private int getCurrentPid() {
        return (int) ProcessHandle.current().pid();
    }

    private void cleanup() {
        // Stop event processing
        running = false;

        // Shutdown event processor threads
        eventProcessorExecutor.shutdown();
        try {
            if (!eventProcessorExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                eventProcessorExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            eventProcessorExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }

        // Close event buffers
        for (EventBuffer buffer : eventBuffers) {
            try {
                buffer.close();
            } catch (Exception e) {
                log.warn("Error closing event buffer", e);
            }
        }
        eventBuffers.clear();

        // Detach and unload programs
        for (Map.Entry<ProbeType, BPFProgram> entry : programs.entrySet()) {
            try {
                entry.getValue().detach();
                entry.getValue().close();
            } catch (Exception e) {
                log.warn("Error detaching probe: {}", entry.getKey(), e);
            }
        }
        programs.clear();
    }

    @Override
    public void close() {
        disableTracing();
    }

    /**
     * Generic event class for unparsed events.
     */
    private static class GenericEvent {
        private final byte[] data;

        public GenericEvent(byte[] data) {
            this.data = data;
        }

        public byte[] getData() {
            return data;
        }
    }
}
