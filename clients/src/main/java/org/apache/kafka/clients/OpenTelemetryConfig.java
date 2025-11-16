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

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

import static org.apache.kafka.common.config.ConfigDef.Importance;
import static org.apache.kafka.common.config.ConfigDef.Range;
import static org.apache.kafka.common.config.ConfigDef.Type;

/**
 * Configuration for OpenTelemetry integration in Kafka clients.
 * <p>
 * This configuration enables native OpenTelemetry tracing, metrics, and logging
 * for Kafka producers, consumers, and brokers.
 */
public class OpenTelemetryConfig extends AbstractConfig {

    /**
     * <code>otel.enabled</code>
     */
    public static final String OTEL_ENABLED_CONFIG = "otel.enabled";
    public static final String OTEL_ENABLED_DOC = "Enable OpenTelemetry instrumentation for distributed tracing and metrics.";
    public static final boolean OTEL_ENABLED_DEFAULT = false;

    /**
     * <code>otel.service.name</code>
     */
    public static final String OTEL_SERVICE_NAME_CONFIG = "otel.service.name";
    public static final String OTEL_SERVICE_NAME_DOC = "The service name to identify this Kafka component in traces and metrics.";
    public static final String OTEL_SERVICE_NAME_DEFAULT = "kafka";

    /**
     * <code>otel.exporter.otlp.endpoint</code>
     */
    public static final String OTEL_EXPORTER_OTLP_ENDPOINT_CONFIG = "otel.exporter.otlp.endpoint";
    public static final String OTEL_EXPORTER_OTLP_ENDPOINT_DOC = "The OTLP endpoint to export traces and metrics (e.g., http://localhost:4317).";
    public static final String OTEL_EXPORTER_OTLP_ENDPOINT_DEFAULT = "http://localhost:4317";

    /**
     * <code>otel.exporter.otlp.protocol</code>
     */
    public static final String OTEL_EXPORTER_OTLP_PROTOCOL_CONFIG = "otel.exporter.otlp.protocol";
    public static final String OTEL_EXPORTER_OTLP_PROTOCOL_DOC = "The protocol to use for OTLP export (grpc or http/protobuf).";
    public static final String OTEL_EXPORTER_OTLP_PROTOCOL_DEFAULT = "grpc";

    /**
     * <code>otel.traces.sampler</code>
     */
    public static final String OTEL_TRACES_SAMPLER_CONFIG = "otel.traces.sampler";
    public static final String OTEL_TRACES_SAMPLER_DOC = "The sampler to use for trace sampling (always_on, always_off, traceidratio, parentbased_always_on, parentbased_always_off, parentbased_traceidratio).";
    public static final String OTEL_TRACES_SAMPLER_DEFAULT = "parentbased_traceidratio";

    /**
     * <code>otel.traces.sampler.ratio</code>
     */
    public static final String OTEL_TRACES_SAMPLER_RATIO_CONFIG = "otel.traces.sampler.ratio";
    public static final String OTEL_TRACES_SAMPLER_RATIO_DOC = "The sampling ratio for traceidratio sampler (0.0 to 1.0).";
    public static final double OTEL_TRACES_SAMPLER_RATIO_DEFAULT = 0.1;

    /**
     * <code>otel.resource.attributes</code>
     */
    public static final String OTEL_RESOURCE_ATTRIBUTES_CONFIG = "otel.resource.attributes";
    public static final String OTEL_RESOURCE_ATTRIBUTES_DOC = "Resource attributes as comma-separated key=value pairs (e.g., kafka.cluster.id=prod,kafka.broker.id=1).";
    public static final String OTEL_RESOURCE_ATTRIBUTES_DEFAULT = "";

    /**
     * <code>otel.metrics.enabled</code>
     */
    public static final String OTEL_METRICS_ENABLED_CONFIG = "otel.metrics.enabled";
    public static final String OTEL_METRICS_ENABLED_DOC = "Enable OpenTelemetry metrics collection.";
    public static final boolean OTEL_METRICS_ENABLED_DEFAULT = true;

    /**
     * <code>otel.traces.enabled</code>
     */
    public static final String OTEL_TRACES_ENABLED_CONFIG = "otel.traces.enabled";
    public static final String OTEL_TRACES_ENABLED_DOC = "Enable OpenTelemetry distributed tracing.";
    public static final boolean OTEL_TRACES_ENABLED_DEFAULT = true;

    /**
     * <code>otel.logs.enabled</code>
     */
    public static final String OTEL_LOGS_ENABLED_CONFIG = "otel.logs.enabled";
    public static final String OTEL_LOGS_ENABLED_DOC = "Enable OpenTelemetry logs export.";
    public static final boolean OTEL_LOGS_ENABLED_DEFAULT = false;

    private static final ConfigDef CONFIG;

    static {
        CONFIG = new ConfigDef()
            .define(OTEL_ENABLED_CONFIG, Type.BOOLEAN, OTEL_ENABLED_DEFAULT, Importance.MEDIUM, OTEL_ENABLED_DOC)
            .define(OTEL_SERVICE_NAME_CONFIG, Type.STRING, OTEL_SERVICE_NAME_DEFAULT, Importance.MEDIUM, OTEL_SERVICE_NAME_DOC)
            .define(OTEL_EXPORTER_OTLP_ENDPOINT_CONFIG, Type.STRING, OTEL_EXPORTER_OTLP_ENDPOINT_DEFAULT, Importance.MEDIUM, OTEL_EXPORTER_OTLP_ENDPOINT_DOC)
            .define(OTEL_EXPORTER_OTLP_PROTOCOL_CONFIG, Type.STRING, OTEL_EXPORTER_OTLP_PROTOCOL_DEFAULT, Importance.LOW, OTEL_EXPORTER_OTLP_PROTOCOL_DOC)
            .define(OTEL_TRACES_SAMPLER_CONFIG, Type.STRING, OTEL_TRACES_SAMPLER_DEFAULT, Importance.MEDIUM, OTEL_TRACES_SAMPLER_DOC)
            .define(OTEL_TRACES_SAMPLER_RATIO_CONFIG, Type.DOUBLE, OTEL_TRACES_SAMPLER_RATIO_DEFAULT, Range.between(0.0, 1.0), Importance.MEDIUM, OTEL_TRACES_SAMPLER_RATIO_DOC)
            .define(OTEL_RESOURCE_ATTRIBUTES_CONFIG, Type.STRING, OTEL_RESOURCE_ATTRIBUTES_DEFAULT, Importance.LOW, OTEL_RESOURCE_ATTRIBUTES_DOC)
            .define(OTEL_METRICS_ENABLED_CONFIG, Type.BOOLEAN, OTEL_METRICS_ENABLED_DEFAULT, Importance.MEDIUM, OTEL_METRICS_ENABLED_DOC)
            .define(OTEL_TRACES_ENABLED_CONFIG, Type.BOOLEAN, OTEL_TRACES_ENABLED_DEFAULT, Importance.MEDIUM, OTEL_TRACES_ENABLED_DOC)
            .define(OTEL_LOGS_ENABLED_CONFIG, Type.BOOLEAN, OTEL_LOGS_ENABLED_DEFAULT, Importance.LOW, OTEL_LOGS_ENABLED_DOC);
    }

    public OpenTelemetryConfig(Map<?, ?> props) {
        super(CONFIG, props);
    }

    public boolean isEnabled() {
        return getBoolean(OTEL_ENABLED_CONFIG);
    }

    public String serviceName() {
        return getString(OTEL_SERVICE_NAME_CONFIG);
    }

    public String otlpEndpoint() {
        return getString(OTEL_EXPORTER_OTLP_ENDPOINT_CONFIG);
    }

    public String otlpProtocol() {
        return getString(OTEL_EXPORTER_OTLP_PROTOCOL_CONFIG);
    }

    public String tracesSampler() {
        return getString(OTEL_TRACES_SAMPLER_CONFIG);
    }

    public double tracesSamplerRatio() {
        return getDouble(OTEL_TRACES_SAMPLER_RATIO_CONFIG);
    }

    public String resourceAttributes() {
        return getString(OTEL_RESOURCE_ATTRIBUTES_CONFIG);
    }

    public boolean isMetricsEnabled() {
        return getBoolean(OTEL_METRICS_ENABLED_CONFIG);
    }

    public boolean isTracesEnabled() {
        return getBoolean(OTEL_TRACES_ENABLED_CONFIG);
    }

    public boolean isLogsEnabled() {
        return getBoolean(OTEL_LOGS_ENABLED_CONFIG);
    }

    public static ConfigDef configDef() {
        return CONFIG;
    }
}
