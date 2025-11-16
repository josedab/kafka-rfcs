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

import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;

import java.util.Map;

/**
 * Configuration for QUIC transport protocol.
 */
public class QUICConfig extends AbstractConfig {

    // Configuration keys
    public static final String QUIC_STREAMS_PER_CONNECTION_CONFIG = "quic.streams.per.connection";
    public static final String QUIC_ZERO_RTT_ENABLED_CONFIG = "quic.0rtt.enabled";
    public static final String QUIC_MIGRATION_ENABLED_CONFIG = "quic.migration.enabled";
    public static final String QUIC_CONGESTION_ALGORITHM_CONFIG = "quic.congestion.algorithm";
    public static final String QUIC_IDLE_TIMEOUT_MS_CONFIG = "quic.idle.timeout.ms";
    public static final String QUIC_MAX_ACK_DELAY_MS_CONFIG = "quic.max.ack.delay.ms";
    public static final String QUIC_DATAGRAM_ENABLED_CONFIG = "quic.datagram.enabled";
    public static final String QUIC_STREAM_FLOW_CONTROL_WINDOW_CONFIG = "quic.stream.flow.control.window";
    public static final String QUIC_CONNECTION_FLOW_CONTROL_WINDOW_CONFIG = "quic.connection.flow.control.window";
    public static final String QUIC_STREAM_POOL_SIZE_CONFIG = "quic.stream.pool.size";
    public static final String QUIC_TLS_VERSION_CONFIG = "quic.tls.version";
    public static final String QUIC_TOKEN_VALIDATION_CONFIG = "quic.token.validation";
    public static final String QUIC_RETRY_ENABLED_CONFIG = "quic.retry.enabled";
    public static final String QUIC_RECEIVE_BUFFER_SIZE_CONFIG = "quic.receive.buffer.size";
    public static final String QUIC_SEND_BUFFER_SIZE_CONFIG = "quic.send.buffer.size";
    public static final String QUIC_PACING_ENABLED_CONFIG = "quic.pacing.enabled";

    // Documentation
    private static final String QUIC_STREAMS_PER_CONNECTION_DOC = "Maximum concurrent streams per QUIC connection";
    private static final String QUIC_ZERO_RTT_ENABLED_DOC = "Enable 0-RTT connection establishment";
    private static final String QUIC_MIGRATION_ENABLED_DOC = "Enable connection migration for network changes";
    private static final String QUIC_CONGESTION_ALGORITHM_DOC = "Congestion control algorithm (BBR, CUBIC, COPA)";
    private static final String QUIC_IDLE_TIMEOUT_MS_DOC = "Idle connection timeout in milliseconds";
    private static final String QUIC_MAX_ACK_DELAY_MS_DOC = "Maximum ACK delay in milliseconds";
    private static final String QUIC_DATAGRAM_ENABLED_DOC = "Enable unreliable datagram support";
    private static final String QUIC_STREAM_FLOW_CONTROL_WINDOW_DOC = "Flow control window per stream in bytes";
    private static final String QUIC_CONNECTION_FLOW_CONTROL_WINDOW_DOC = "Flow control window per connection in bytes";
    private static final String QUIC_STREAM_POOL_SIZE_DOC = "Reusable stream pool size";
    private static final String QUIC_TLS_VERSION_DOC = "TLS version (always 1.3 for QUIC)";
    private static final String QUIC_TOKEN_VALIDATION_DOC = "Enable address validation tokens";
    private static final String QUIC_RETRY_ENABLED_DOC = "Enable retry for amplification protection";
    private static final String QUIC_RECEIVE_BUFFER_SIZE_DOC = "Receive buffer size in bytes";
    private static final String QUIC_SEND_BUFFER_SIZE_DOC = "Send buffer size in bytes";
    private static final String QUIC_PACING_ENABLED_DOC = "Enable packet pacing";

    // Default values
    private static final int DEFAULT_MAX_STREAMS = 100;
    private static final boolean DEFAULT_ZERO_RTT_ENABLED = true;
    private static final boolean DEFAULT_MIGRATION_ENABLED = true;
    private static final String DEFAULT_CONGESTION_ALGORITHM = "BBR";
    private static final int DEFAULT_IDLE_TIMEOUT_MS = 30000;
    private static final int DEFAULT_MAX_ACK_DELAY_MS = 25;
    private static final boolean DEFAULT_DATAGRAM_ENABLED = false;
    private static final int DEFAULT_STREAM_FLOW_CONTROL_WINDOW = 1048576; // 1MB
    private static final int DEFAULT_CONNECTION_FLOW_CONTROL_WINDOW = 10485760; // 10MB
    private static final int DEFAULT_STREAM_POOL_SIZE = 50;
    private static final String DEFAULT_TLS_VERSION = "1.3";
    private static final boolean DEFAULT_TOKEN_VALIDATION = true;
    private static final boolean DEFAULT_RETRY_ENABLED = true;
    private static final int DEFAULT_RECEIVE_BUFFER_SIZE = 4194304; // 4MB
    private static final int DEFAULT_SEND_BUFFER_SIZE = 4194304; // 4MB
    private static final boolean DEFAULT_PACING_ENABLED = true;

    private static final ConfigDef CONFIG;

    static {
        CONFIG = new ConfigDef()
            .define(QUIC_STREAMS_PER_CONNECTION_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_MAX_STREAMS,
                ConfigDef.Importance.MEDIUM,
                QUIC_STREAMS_PER_CONNECTION_DOC)
            .define(QUIC_ZERO_RTT_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                DEFAULT_ZERO_RTT_ENABLED,
                ConfigDef.Importance.HIGH,
                QUIC_ZERO_RTT_ENABLED_DOC)
            .define(QUIC_MIGRATION_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                DEFAULT_MIGRATION_ENABLED,
                ConfigDef.Importance.MEDIUM,
                QUIC_MIGRATION_ENABLED_DOC)
            .define(QUIC_CONGESTION_ALGORITHM_CONFIG,
                ConfigDef.Type.STRING,
                DEFAULT_CONGESTION_ALGORITHM,
                ConfigDef.Importance.MEDIUM,
                QUIC_CONGESTION_ALGORITHM_DOC)
            .define(QUIC_IDLE_TIMEOUT_MS_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_IDLE_TIMEOUT_MS,
                ConfigDef.Importance.MEDIUM,
                QUIC_IDLE_TIMEOUT_MS_DOC)
            .define(QUIC_MAX_ACK_DELAY_MS_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_MAX_ACK_DELAY_MS,
                ConfigDef.Importance.LOW,
                QUIC_MAX_ACK_DELAY_MS_DOC)
            .define(QUIC_DATAGRAM_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                DEFAULT_DATAGRAM_ENABLED,
                ConfigDef.Importance.LOW,
                QUIC_DATAGRAM_ENABLED_DOC)
            .define(QUIC_STREAM_FLOW_CONTROL_WINDOW_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_STREAM_FLOW_CONTROL_WINDOW,
                ConfigDef.Importance.MEDIUM,
                QUIC_STREAM_FLOW_CONTROL_WINDOW_DOC)
            .define(QUIC_CONNECTION_FLOW_CONTROL_WINDOW_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_CONNECTION_FLOW_CONTROL_WINDOW,
                ConfigDef.Importance.MEDIUM,
                QUIC_CONNECTION_FLOW_CONTROL_WINDOW_DOC)
            .define(QUIC_STREAM_POOL_SIZE_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_STREAM_POOL_SIZE,
                ConfigDef.Importance.LOW,
                QUIC_STREAM_POOL_SIZE_DOC)
            .define(QUIC_TLS_VERSION_CONFIG,
                ConfigDef.Type.STRING,
                DEFAULT_TLS_VERSION,
                ConfigDef.Importance.HIGH,
                QUIC_TLS_VERSION_DOC)
            .define(QUIC_TOKEN_VALIDATION_CONFIG,
                ConfigDef.Type.BOOLEAN,
                DEFAULT_TOKEN_VALIDATION,
                ConfigDef.Importance.MEDIUM,
                QUIC_TOKEN_VALIDATION_DOC)
            .define(QUIC_RETRY_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                DEFAULT_RETRY_ENABLED,
                ConfigDef.Importance.MEDIUM,
                QUIC_RETRY_ENABLED_DOC)
            .define(QUIC_RECEIVE_BUFFER_SIZE_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_RECEIVE_BUFFER_SIZE,
                ConfigDef.Importance.MEDIUM,
                QUIC_RECEIVE_BUFFER_SIZE_DOC)
            .define(QUIC_SEND_BUFFER_SIZE_CONFIG,
                ConfigDef.Type.INT,
                DEFAULT_SEND_BUFFER_SIZE,
                ConfigDef.Importance.MEDIUM,
                QUIC_SEND_BUFFER_SIZE_DOC)
            .define(QUIC_PACING_ENABLED_CONFIG,
                ConfigDef.Type.BOOLEAN,
                DEFAULT_PACING_ENABLED,
                ConfigDef.Importance.LOW,
                QUIC_PACING_ENABLED_DOC);
    }

    public QUICConfig(Map<?, ?> props) {
        super(CONFIG, props);
    }

    public int maxStreamsPerConnection() {
        return getInt(QUIC_STREAMS_PER_CONNECTION_CONFIG);
    }

    public boolean zeroRTTEnabled() {
        return getBoolean(QUIC_ZERO_RTT_ENABLED_CONFIG);
    }

    public boolean migrationEnabled() {
        return getBoolean(QUIC_MIGRATION_ENABLED_CONFIG);
    }

    public String congestionAlgorithm() {
        return getString(QUIC_CONGESTION_ALGORITHM_CONFIG);
    }

    public int idleTimeoutMs() {
        return getInt(QUIC_IDLE_TIMEOUT_MS_CONFIG);
    }

    public int maxAckDelayMs() {
        return getInt(QUIC_MAX_ACK_DELAY_MS_CONFIG);
    }

    public boolean datagramEnabled() {
        return getBoolean(QUIC_DATAGRAM_ENABLED_CONFIG);
    }

    public int streamFlowControlWindow() {
        return getInt(QUIC_STREAM_FLOW_CONTROL_WINDOW_CONFIG);
    }

    public int connectionFlowControlWindow() {
        return getInt(QUIC_CONNECTION_FLOW_CONTROL_WINDOW_CONFIG);
    }

    public int streamPoolSize() {
        return getInt(QUIC_STREAM_POOL_SIZE_CONFIG);
    }

    public String tlsVersion() {
        return getString(QUIC_TLS_VERSION_CONFIG);
    }

    public boolean tokenValidation() {
        return getBoolean(QUIC_TOKEN_VALIDATION_CONFIG);
    }

    public boolean retryEnabled() {
        return getBoolean(QUIC_RETRY_ENABLED_CONFIG);
    }

    public int receiveBufferSize() {
        return getInt(QUIC_RECEIVE_BUFFER_SIZE_CONFIG);
    }

    public int sendBufferSize() {
        return getInt(QUIC_SEND_BUFFER_SIZE_CONFIG);
    }

    public boolean pacingEnabled() {
        return getBoolean(QUIC_PACING_ENABLED_CONFIG);
    }
}
