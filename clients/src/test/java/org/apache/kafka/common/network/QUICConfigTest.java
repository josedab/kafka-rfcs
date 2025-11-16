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
package org.apache.kafka.common.network;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for QUICConfig
 */
public class QUICConfigTest {

    @Test
    public void testDefaultConfiguration() {
        QUICConfig config = new QUICConfig(new HashMap<>());

        assertEquals(100, config.maxStreamsPerConnection());
        assertTrue(config.zeroRTTEnabled());
        assertTrue(config.migrationEnabled());
        assertEquals("BBR", config.congestionAlgorithm());
        assertEquals(30000, config.idleTimeoutMs());
        assertEquals(25, config.maxAckDelayMs());
        assertFalse(config.datagramEnabled());
        assertEquals(1048576, config.streamFlowControlWindow());
        assertEquals(10485760, config.connectionFlowControlWindow());
        assertEquals(50, config.streamPoolSize());
        assertEquals("1.3", config.tlsVersion());
        assertTrue(config.tokenValidation());
        assertTrue(config.retryEnabled());
        assertEquals(4194304, config.receiveBufferSize());
        assertEquals(4194304, config.sendBufferSize());
        assertTrue(config.pacingEnabled());
    }

    @Test
    public void testCustomConfiguration() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_STREAMS_PER_CONNECTION_CONFIG, 200);
        configs.put(QUICConfig.QUIC_ZERO_RTT_ENABLED_CONFIG, false);
        configs.put(QUICConfig.QUIC_MIGRATION_ENABLED_CONFIG, false);
        configs.put(QUICConfig.QUIC_CONGESTION_ALGORITHM_CONFIG, "CUBIC");
        configs.put(QUICConfig.QUIC_IDLE_TIMEOUT_MS_CONFIG, 60000);
        configs.put(QUICConfig.QUIC_MAX_ACK_DELAY_MS_CONFIG, 50);
        configs.put(QUICConfig.QUIC_DATAGRAM_ENABLED_CONFIG, true);

        QUICConfig config = new QUICConfig(configs);

        assertEquals(200, config.maxStreamsPerConnection());
        assertFalse(config.zeroRTTEnabled());
        assertFalse(config.migrationEnabled());
        assertEquals("CUBIC", config.congestionAlgorithm());
        assertEquals(60000, config.idleTimeoutMs());
        assertEquals(50, config.maxAckDelayMs());
        assertTrue(config.datagramEnabled());
    }

    @Test
    public void testBufferSizeConfiguration() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_RECEIVE_BUFFER_SIZE_CONFIG, 8388608); // 8MB
        configs.put(QUICConfig.QUIC_SEND_BUFFER_SIZE_CONFIG, 8388608); // 8MB

        QUICConfig config = new QUICConfig(configs);

        assertEquals(8388608, config.receiveBufferSize());
        assertEquals(8388608, config.sendBufferSize());
    }

    @Test
    public void testFlowControlConfiguration() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_STREAM_FLOW_CONTROL_WINDOW_CONFIG, 2097152); // 2MB
        configs.put(QUICConfig.QUIC_CONNECTION_FLOW_CONTROL_WINDOW_CONFIG, 20971520); // 20MB

        QUICConfig config = new QUICConfig(configs);

        assertEquals(2097152, config.streamFlowControlWindow());
        assertEquals(20971520, config.connectionFlowControlWindow());
    }

    @Test
    public void testSecurityConfiguration() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_TLS_VERSION_CONFIG, "1.3");
        configs.put(QUICConfig.QUIC_TOKEN_VALIDATION_CONFIG, true);
        configs.put(QUICConfig.QUIC_RETRY_ENABLED_CONFIG, true);

        QUICConfig config = new QUICConfig(configs);

        assertEquals("1.3", config.tlsVersion());
        assertTrue(config.tokenValidation());
        assertTrue(config.retryEnabled());
    }

    @Test
    public void testStreamPoolConfiguration() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_STREAM_POOL_SIZE_CONFIG, 100);

        QUICConfig config = new QUICConfig(configs);

        assertEquals(100, config.streamPoolSize());
    }

    @Test
    public void testCongestionAlgorithmOptions() {
        String[] algorithms = {"BBR", "CUBIC", "COPA", "PCC"};

        for (String algorithm : algorithms) {
            Map<String, Object> configs = new HashMap<>();
            configs.put(QUICConfig.QUIC_CONGESTION_ALGORITHM_CONFIG, algorithm);

            QUICConfig config = new QUICConfig(configs);
            assertEquals(algorithm, config.congestionAlgorithm());
        }
    }
}
