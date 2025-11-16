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

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.memory.MemoryPool;
import org.apache.kafka.common.security.auth.SecurityProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.SelectionKey;
import java.util.Map;

/**
 * ChannelBuilder implementation for QUIC protocol.
 * Creates KafkaChannel instances with QUIC transport layer.
 */
public class QUICChannelBuilder implements ChannelBuilder {
    private static final Logger log = LoggerFactory.getLogger(QUICChannelBuilder.class);

    private QUICConfig quicConfig;
    private ListenerName listenerName;

    @Override
    public void configure(Map<String, ?> configs) throws KafkaException {
        try {
            this.quicConfig = new QUICConfig(configs);
            log.info("QUIC channel builder configured with 0-RTT: {}, migration: {}, congestion: {}",
                quicConfig.zeroRTTEnabled(),
                quicConfig.migrationEnabled(),
                quicConfig.congestionAlgorithm());
        } catch (Exception e) {
            throw new KafkaException("Failed to configure QUIC channel builder", e);
        }
    }

    @Override
    public KafkaChannel buildChannel(String id,
                                      SelectionKey key,
                                      int maxReceiveSize,
                                      MemoryPool memoryPool,
                                      ChannelMetadataRegistry metadataRegistry) throws KafkaException {
        try {
            // Get remote address from the selection key
            InetSocketAddress remoteAddress = getRemoteAddress(key);

            // Create QUIC transport layer
            QUICTransportLayer transportLayer = new QUICTransportLayer(
                id,
                key,
                remoteAddress,
                quicConfig
            );

            // Build authenticator (QUIC uses TLS 1.3 by default)
            Authenticator authenticator = new QUICAuthenticator(quicConfig);

            // Create and return the Kafka channel
            KafkaChannel channel = buildKafkaChannel(
                id,
                transportLayer,
                authenticator,
                maxReceiveSize,
                memoryPool,
                metadataRegistry
            );

            log.debug("Built QUIC channel: {}", id);
            return channel;

        } catch (Exception e) {
            throw new KafkaException("Failed to build QUIC channel: " + id, e);
        }
    }

    @Override
    public void close() {
        log.info("Closing QUIC channel builder");
    }

    /**
     * Build a KafkaChannel with the given components
     */
    private KafkaChannel buildKafkaChannel(String id,
                                           TransportLayer transportLayer,
                                           Authenticator authenticator,
                                           int maxReceiveSize,
                                           MemoryPool memoryPool,
                                           ChannelMetadataRegistry metadataRegistry) {
        return new KafkaChannel(
            id,
            transportLayer,
            authenticator,
            maxReceiveSize,
            memoryPool,
            metadataRegistry
        );
    }

    /**
     * Extract remote address from selection key
     */
    private InetSocketAddress getRemoteAddress(SelectionKey key) throws IOException {
        if (key.channel() instanceof java.nio.channels.DatagramChannel) {
            // For UDP-based QUIC
            java.nio.channels.DatagramChannel channel = (java.nio.channels.DatagramChannel) key.channel();
            return (InetSocketAddress) channel.getRemoteAddress();
        }
        // Fallback to placeholder address
        return new InetSocketAddress("localhost", 0);
    }

    /**
     * Simple authenticator for QUIC (TLS 1.3 is built into QUIC)
     */
    private static class QUICAuthenticator implements Authenticator {
        private final QUICConfig config;
        private boolean complete = false;

        public QUICAuthenticator(QUICConfig config) {
            this.config = config;
        }

        @Override
        public void authenticate() throws IOException {
            // QUIC handles authentication through TLS 1.3 handshake
            // This is integrated into the transport layer
            complete = true;
        }

        @Override
        public boolean complete() {
            return complete;
        }

        @Override
        public Long serverSessionExpirationTimeNanos() {
            return null;
        }

        @Override
        public Long reauthenticationLatencyMs() {
            return null;
        }

        @Override
        public void close() {
            // No-op
        }
    }
}
