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

package org.apache.kafka.clients;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.exporter.logging.LoggingMetricExporter;
import io.opentelemetry.exporter.logging.LoggingSpanExporter;
import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import io.opentelemetry.semconv.ResourceAttributes;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Core OpenTelemetry integration for Apache Kafka.
 * <p>
 * This class manages the OpenTelemetry SDK lifecycle and provides access to
 * tracer and meter instances for distributed tracing and metrics collection.
 * <p>
 * Features:
 * <ul>
 *   <li>Distributed tracing across producer, broker, and consumer</li>
 *   <li>OTLP metrics export to observability backends</li>
 *   <li>W3C Trace Context propagation</li>
 *   <li>Configurable sampling strategies</li>
 * </ul>
 */
public class KafkaOpenTelemetry {

    private static final Logger log = LoggerFactory.getLogger(KafkaOpenTelemetry.class);
    private static final String INSTRUMENTATION_NAME = "org.apache.kafka";
    private static final String INSTRUMENTATION_VERSION = "4.2.0";

    private static volatile OpenTelemetry openTelemetry;
    private static volatile Tracer tracer;
    private static volatile Meter meter;
    private static final AtomicBoolean initialized = new AtomicBoolean(false);

    /**
     * Initialize OpenTelemetry SDK with the provided configuration.
     * <p>
     * This method should be called once during application startup. Multiple
     * calls will be ignored if already initialized.
     *
     * @param config the OpenTelemetry configuration
     */
    public static synchronized void initialize(OpenTelemetryConfig config) {
        if (initialized.get()) {
            log.debug("OpenTelemetry already initialized, skipping");
            return;
        }

        if (!config.isEnabled()) {
            log.info("OpenTelemetry is disabled");
            openTelemetry = OpenTelemetry.noop();
            tracer = openTelemetry.getTracer(INSTRUMENTATION_NAME);
            meter = openTelemetry.getMeter(INSTRUMENTATION_NAME);
            initialized.set(true);
            return;
        }

        log.info("Initializing OpenTelemetry with service name: {}", config.serviceName());

        try {
            Resource resource = buildResource(config);
            SdkTracerProvider tracerProvider = buildTracerProvider(config, resource);
            SdkMeterProvider meterProvider = buildMeterProvider(config, resource);

            openTelemetry = OpenTelemetrySdk.builder()
                .setTracerProvider(tracerProvider)
                .setMeterProvider(meterProvider)
                .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
                .buildAndRegisterGlobal();

            tracer = openTelemetry.getTracer(INSTRUMENTATION_NAME, INSTRUMENTATION_VERSION);
            meter = openTelemetry.getMeter(INSTRUMENTATION_NAME);

            initialized.set(true);
            log.info("OpenTelemetry initialized successfully");

        } catch (Exception e) {
            log.error("Failed to initialize OpenTelemetry, falling back to noop", e);
            openTelemetry = OpenTelemetry.noop();
            tracer = openTelemetry.getTracer(INSTRUMENTATION_NAME);
            meter = openTelemetry.getMeter(INSTRUMENTATION_NAME);
            initialized.set(true);
        }
    }

    /**
     * Initialize OpenTelemetry with default configuration from system properties and environment.
     * <p>
     * This uses the global OpenTelemetry instance configured via the OpenTelemetry
     * autoconfigure module or environment variables.
     */
    public static synchronized void initializeGlobal() {
        if (initialized.get()) {
            log.debug("OpenTelemetry already initialized, skipping");
            return;
        }

        log.info("Initializing OpenTelemetry from global configuration");
        openTelemetry = GlobalOpenTelemetry.get();
        tracer = openTelemetry.getTracer(INSTRUMENTATION_NAME, INSTRUMENTATION_VERSION);
        meter = openTelemetry.getMeter(INSTRUMENTATION_NAME);
        initialized.set(true);
    }

    /**
     * Get the global OpenTelemetry instance.
     *
     * @return the OpenTelemetry instance
     */
    public static OpenTelemetry get() {
        if (!initialized.get()) {
            initializeGlobal();
        }
        return openTelemetry;
    }

    /**
     * Get the tracer for Kafka instrumentation.
     *
     * @return the tracer instance
     */
    public static Tracer getTracer() {
        if (!initialized.get()) {
            initializeGlobal();
        }
        return tracer;
    }

    /**
     * Get the meter for Kafka metrics.
     *
     * @return the meter instance
     */
    public static Meter getMeter() {
        if (!initialized.get()) {
            initializeGlobal();
        }
        return meter;
    }

    /**
     * Check if OpenTelemetry has been initialized.
     *
     * @return true if initialized, false otherwise
     */
    public static boolean isInitialized() {
        return initialized.get();
    }

    /**
     * Shutdown OpenTelemetry and flush remaining telemetry data.
     * <p>
     * This should be called during application shutdown to ensure all
     * spans and metrics are exported.
     */
    public static synchronized void shutdown() {
        if (!initialized.get()) {
            return;
        }

        log.info("Shutting down OpenTelemetry");
        if (openTelemetry instanceof OpenTelemetrySdk) {
            ((OpenTelemetrySdk) openTelemetry).close();
        }
        initialized.set(false);
    }

    private static Resource buildResource(OpenTelemetryConfig config) {
        AttributesBuilder attributesBuilder = Attributes.builder()
            .put(ResourceAttributes.SERVICE_NAME, config.serviceName());

        // Parse resource attributes from config
        String resourceAttrs = config.resourceAttributes();
        if (!resourceAttrs.isEmpty()) {
            Map<String, String> attributes = parseAttributes(resourceAttrs);
            attributes.forEach(attributesBuilder::put);
        }

        return Resource.create(attributesBuilder.build());
    }

    private static SdkTracerProvider buildTracerProvider(OpenTelemetryConfig config, Resource resource) {
        if (!config.isTracesEnabled()) {
            return SdkTracerProvider.builder()
                .setResource(resource)
                .build();
        }

        Sampler sampler = buildSampler(config);

        SdkTracerProvider.Builder builder = SdkTracerProvider.builder()
            .setResource(resource)
            .setSampler(sampler);

        // Configure OTLP exporter or logging exporter
        if ("grpc".equalsIgnoreCase(config.otlpProtocol())) {
            OtlpGrpcSpanExporter spanExporter = OtlpGrpcSpanExporter.builder()
                .setEndpoint(config.otlpEndpoint())
                .build();
            builder.addSpanProcessor(BatchSpanProcessor.builder(spanExporter).build());
        } else {
            // Fallback to logging exporter for development
            builder.addSpanProcessor(BatchSpanProcessor.builder(LoggingSpanExporter.create()).build());
        }

        return builder.build();
    }

    private static SdkMeterProvider buildMeterProvider(OpenTelemetryConfig config, Resource resource) {
        if (!config.isMetricsEnabled()) {
            return SdkMeterProvider.builder()
                .setResource(resource)
                .build();
        }

        SdkMeterProvider.Builder builder = SdkMeterProvider.builder()
            .setResource(resource);

        // Configure OTLP metrics exporter or logging exporter
        if ("grpc".equalsIgnoreCase(config.otlpProtocol())) {
            OtlpGrpcMetricExporter metricExporter = OtlpGrpcMetricExporter.builder()
                .setEndpoint(config.otlpEndpoint())
                .build();
            builder.registerMetricReader(PeriodicMetricReader.builder(metricExporter)
                .setInterval(Duration.ofSeconds(60))
                .build());
        } else {
            // Fallback to logging exporter for development
            builder.registerMetricReader(PeriodicMetricReader.builder(LoggingMetricExporter.create())
                .setInterval(Duration.ofSeconds(60))
                .build());
        }

        return builder.build();
    }

    private static Sampler buildSampler(OpenTelemetryConfig config) {
        String samplerName = config.tracesSampler();
        double ratio = config.tracesSamplerRatio();

        switch (samplerName.toLowerCase()) {
            case "always_on":
                return Sampler.alwaysOn();
            case "always_off":
                return Sampler.alwaysOff();
            case "traceidratio":
                return Sampler.traceIdRatioBased(ratio);
            case "parentbased_always_on":
                return Sampler.parentBased(Sampler.alwaysOn());
            case "parentbased_always_off":
                return Sampler.parentBased(Sampler.alwaysOff());
            case "parentbased_traceidratio":
            default:
                return Sampler.parentBased(Sampler.traceIdRatioBased(ratio));
        }
    }

    private static Map<String, String> parseAttributes(String attributes) {
        Map<String, String> result = new HashMap<>();
        if (attributes == null || attributes.trim().isEmpty()) {
            return result;
        }

        String[] pairs = attributes.split(",");
        for (String pair : pairs) {
            String[] kv = pair.split("=", 2);
            if (kv.length == 2) {
                result.put(kv[0].trim(), kv[1].trim());
            }
        }
        return result;
    }
}
