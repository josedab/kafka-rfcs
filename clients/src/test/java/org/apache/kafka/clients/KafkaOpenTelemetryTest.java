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

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.metrics.Meter;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for KafkaOpenTelemetry integration.
 */
class KafkaOpenTelemetryTest {

    @BeforeEach
    void setUp() {
        // Reset initialization state before each test
        KafkaOpenTelemetry.shutdown();
    }

    @AfterEach
    void tearDown() {
        KafkaOpenTelemetry.shutdown();
    }

    @Test
    void testInitializeWithConfig() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_ENABLED_CONFIG, true);
        props.put(OpenTelemetryConfig.OTEL_SERVICE_NAME_CONFIG, "test-kafka");
        props.put(OpenTelemetryConfig.OTEL_EXPORTER_OTLP_ENDPOINT_CONFIG, "http://localhost:4317");

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        KafkaOpenTelemetry.initialize(config);

        assertTrue(KafkaOpenTelemetry.isInitialized());
        assertNotNull(KafkaOpenTelemetry.get());
        assertNotNull(KafkaOpenTelemetry.getTracer());
        assertNotNull(KafkaOpenTelemetry.getMeter());
    }

    @Test
    void testInitializeDisabled() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_ENABLED_CONFIG, false);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        KafkaOpenTelemetry.initialize(config);

        assertTrue(KafkaOpenTelemetry.isInitialized());
        assertNotNull(KafkaOpenTelemetry.get());
        // Should return noop instances
        assertNotNull(KafkaOpenTelemetry.getTracer());
        assertNotNull(KafkaOpenTelemetry.getMeter());
    }

    @Test
    void testInitializeGlobal() {
        KafkaOpenTelemetry.initializeGlobal();

        assertTrue(KafkaOpenTelemetry.isInitialized());
        assertNotNull(KafkaOpenTelemetry.get());
        assertNotNull(KafkaOpenTelemetry.getTracer());
        assertNotNull(KafkaOpenTelemetry.getMeter());
    }

    @Test
    void testMultipleInitializationsIgnored() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_ENABLED_CONFIG, true);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        KafkaOpenTelemetry.initialize(config);

        OpenTelemetry first = KafkaOpenTelemetry.get();

        // Second initialization should be ignored
        KafkaOpenTelemetry.initialize(config);
        OpenTelemetry second = KafkaOpenTelemetry.get();

        assertSame(first, second);
    }

    @Test
    void testShutdown() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_ENABLED_CONFIG, true);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        KafkaOpenTelemetry.initialize(config);

        assertTrue(KafkaOpenTelemetry.isInitialized());

        KafkaOpenTelemetry.shutdown();

        assertFalse(KafkaOpenTelemetry.isInitialized());
    }

    @Test
    void testGetBeforeInitialize() {
        // Should auto-initialize with global config
        OpenTelemetry otel = KafkaOpenTelemetry.get();
        assertNotNull(otel);
        assertTrue(KafkaOpenTelemetry.isInitialized());
    }

    @Test
    void testGetTracerBeforeInitialize() {
        // Should auto-initialize with global config
        Tracer tracer = KafkaOpenTelemetry.getTracer();
        assertNotNull(tracer);
        assertTrue(KafkaOpenTelemetry.isInitialized());
    }

    @Test
    void testGetMeterBeforeInitialize() {
        // Should auto-initialize with global config
        Meter meter = KafkaOpenTelemetry.getMeter();
        assertNotNull(meter);
        assertTrue(KafkaOpenTelemetry.isInitialized());
    }

    @Test
    void testConfigWithResourceAttributes() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_ENABLED_CONFIG, true);
        props.put(OpenTelemetryConfig.OTEL_SERVICE_NAME_CONFIG, "test-kafka");
        props.put(OpenTelemetryConfig.OTEL_RESOURCE_ATTRIBUTES_CONFIG,
            "kafka.cluster.id=test-cluster,kafka.broker.id=1");

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        assertEquals("test-cluster,kafka.broker.id=1", config.resourceAttributes());

        KafkaOpenTelemetry.initialize(config);
        assertTrue(KafkaOpenTelemetry.isInitialized());
    }

    @Test
    void testConfigSamplingRatio() {
        Map<Object, Object> props = new HashMap<>();
        props.put(OpenTelemetryConfig.OTEL_ENABLED_CONFIG, true);
        props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_CONFIG, "traceidratio");
        props.put(OpenTelemetryConfig.OTEL_TRACES_SAMPLER_RATIO_CONFIG, 0.5);

        OpenTelemetryConfig config = new OpenTelemetryConfig(props);
        assertEquals(0.5, config.tracesSamplerRatio());

        KafkaOpenTelemetry.initialize(config);
        assertTrue(KafkaOpenTelemetry.isInitialized());
    }
}
