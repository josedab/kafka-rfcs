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

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for OpenTelemetryConfig.
 */
class OpenTelemetryConfigTest {

    @Test
    void testDefaultConfiguration() {
        Map<Object, Object> props = new HashMap<>();
        OpenTelemetryConfig config = new OpenTelemetryConfig(props);

        assertFalse(config.isEnabled());
        assertEquals("kafka", config.serviceName());
        assertEquals("http://localhost:4317", config.otlpEndpoint());
        assertEquals("grpc", config.otlpProtocol());
        assertEquals("parentbased_traceidratio", config.tracesSampler());
        assertEquals(0.1, config.tracesSamplerRatio());
        assertEquals("", config.resourceAttributes());
        assertTrue(config.isMetricsEnabled());
        assertTrue(config.isTracesEnabled());
        assertFalse(config.isLogsEnabled());
    }

    @Test
    void testCustomConfiguration() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_ENABLED_CONFIG, true);
        props.put(OpenTelemetryConfig.OTEL_SERVICE_NAME_CONFIG, "my-kafka-service");
        props.put(OpenTelemetryConfig.OTEL_EXPORTER_OTLP_ENDPOINT_CONFIG, "http://collector:4317");
        props.put(OpenTelemetryConfig.OTEL_EXPORTER_OTLP_PROTOCOL_CONFIG, "http/protobuf");
        props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_CONFIG, "always_on");
        props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_RATIO_CONFIG, 1.0);
        props.put(OpenTelemetryConfig.OTEL_RESOURCE_ATTRIBUTES_CONFIG, "env=prod,region=us-west");
        props.put(OpenTelemetryConfig.OTEL_METRICS_ENABLED_CONFIG, false);
        props.put(OpenTelemetryConfig.OTEL_TRACES_ENABLED_CONFIG, false);
        props.put(OpenTelemetryConfig.OTEL_LOGS_ENABLED_CONFIG, true);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);

        assertTrue(config.isEnabled());
        assertEquals("my-kafka-service", config.serviceName());
        assertEquals("http://collector:4317", config.otlpEndpoint());
        assertEquals("http/protobuf", config.otlpProtocol());
        assertEquals("always_on", config.tracesSampler());
        assertEquals(1.0, config.tracesSamplerRatio());
        assertEquals("env=prod,region=us-west", config.resourceAttributes());
        assertFalse(config.isMetricsEnabled());
        assertFalse(config.isTracesEnabled());
        assertTrue(config.isLogsEnabled());
    }

    @Test
    void testSamplingRatioValidation() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_RATIO_CONFIG, 0.5);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        assertEquals(0.5, config.tracesSamplerRatio());
    }

    @Test
    void testMinSamplingRatio() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_RATIO_CONFIG, 0.0);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        assertEquals(0.0, config.tracesSamplerRatio());
    }

    @Test
    void testMaxSamplingRatio() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_RATIO_CONFIG, 1.0);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        assertEquals(1.0, config.tracesSamplerRatio());
    }

    @Test
    void testEnabledByDefault() {
        Map<Object, Object> props = new HashMap<>();
        OpenTelemetryConfig config = new OpenTelemetryConfig(props);

        assertFalse(config.isEnabled());
    }

    @Test
    void testResourceAttributesEmpty() {
        Map<Object, Object> props = new HashMap<>();
        OpenTelemetryConfig config = new OpenTelemetryConfig(props);

        assertEquals("", config.resourceAttributes());
    }

    @Test
    void testAllSamplers() {
        String[] samplers = {
            "always_on",
            "always_off",
            "traceidratio",
            "parentbased_always_on",
            "parentbased_always_off",
            "parentbased_traceidratio"
        };

        for (String sampler : samplers) {
            Map<Object, Object> props = new HashMap<>();
            props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_CONFIG, sampler);

            OpenTelemetryConfig config = new OpenTelemetryConfig(props);
            assertEquals(sampler, config.tracesSampler());
        }
    }
}
