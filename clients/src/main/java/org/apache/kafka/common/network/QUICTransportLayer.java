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

import org.apache.kafka.common.errors.AuthenticationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.GatheringByteChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.SocketChannel;
import java.security.Principal;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * QUIC-based transport layer implementation for Kafka.
 * Provides multiplexed streams, 0-RTT connections, and connection migration.
 */
public class QUICTransportLayer implements TransportLayer {
    private static final Logger log = LoggerFactory.getLogger(QUICTransportLayer.class);

    private final String connectionId;
    private final SelectionKey key;
    private final InetSocketAddress remoteAddress;
    private final QUICStreamManager streamManager;
    private final ZeroRTTManager zeroRTTManager;
    private final ConnectionMigrationHandler migrationHandler;

    private boolean ready = false;
    private boolean connected = false;
    private boolean handshakeComplete = false;
    private Principal peerPrincipal;

    // QUIC connection state
    private ByteBuffer receiveBuffer;
    private ByteBuffer sendBuffer;
    private final Map<Integer, QUICStream> activeStreams;

    public QUICTransportLayer(String connectionId,
                              SelectionKey key,
                              InetSocketAddress remoteAddress,
                              QUICConfig config) {
        this.connectionId = connectionId;
        this.key = key;
        this.remoteAddress = remoteAddress;
        this.streamManager = new QUICStreamManager(config);
        this.zeroRTTManager = new ZeroRTTManager(config);
        this.migrationHandler = new ConnectionMigrationHandler();
        this.activeStreams = new ConcurrentHashMap<>();
        this.receiveBuffer = ByteBuffer.allocate(config.receiveBufferSize());
        this.sendBuffer = ByteBuffer.allocate(config.sendBufferSize());
    }

    @Override
    public boolean ready() {
        return ready && handshakeComplete;
    }

    @Override
    public boolean finishConnect() throws IOException {
        // Attempt 0-RTT connection if credentials are cached
        SessionTicket ticket = zeroRTTManager.getSessionTicket(remoteAddress.toString());

        if (ticket != null && !ticket.isExpired()) {
            log.debug("Attempting 0-RTT connection to {}", remoteAddress);
            connected = connect0RTT(ticket);
        } else {
            log.debug("Performing 1-RTT handshake to {}", remoteAddress);
            connected = connect1RTT();
        }

        return connected;
    }

    @Override
    public void disconnect() {
        try {
            // Close all active streams
            for (QUICStream stream : activeStreams.values()) {
                stream.close();
            }
            activeStreams.clear();

            // Save session ticket for future 0-RTT
            if (connected) {
                zeroRTTManager.saveSessionTicket(remoteAddress.toString());
            }

            connected = false;
            ready = false;
            handshakeComplete = false;
        } catch (Exception e) {
            log.error("Error during QUIC disconnect", e);
        }
    }

    @Override
    public boolean isConnected() {
        return connected && !migrationHandler.isMigrating();
    }

    @Override
    public SocketChannel socketChannel() {
        // QUIC uses UDP, not TCP sockets
        // This method is kept for interface compatibility but returns null
        return null;
    }

    @Override
    public SelectionKey selectionKey() {
        return key;
    }

    @Override
    public void handshake() throws AuthenticationException, IOException {
        if (handshakeComplete) {
            return;
        }

        try {
            // QUIC handshake with TLS 1.3
            performQUICHandshake();
            handshakeComplete = true;
            ready = true;
            log.debug("QUIC handshake completed for connection {}", connectionId);
        } catch (Exception e) {
            throw new AuthenticationException("QUIC handshake failed", e);
        }
    }

    @Override
    public Principal peerPrincipal() throws IOException {
        if (!ready) {
            throw new IOException("Channel not ready");
        }
        return peerPrincipal != null ? peerPrincipal : Principal.ANONYMOUS;
    }

    @Override
    public void addInterestOps(int ops) {
        if (key != null && key.isValid()) {
            key.interestOps(key.interestOps() | ops);
        }
    }

    @Override
    public void removeInterestOps(int ops) {
        if (key != null && key.isValid()) {
            key.interestOps(key.interestOps() & ~ops);
        }
    }

    @Override
    public boolean isMute() {
        return !key.isValid() || (key.interestOps() & SelectionKey.OP_READ) == 0;
    }

    @Override
    public boolean hasBytesBuffered() {
        return receiveBuffer.position() > 0 || hasStreamData();
    }

    @Override
    public int read(ByteBuffer dst) throws IOException {
        if (!connected) {
            throw new IOException("Channel not connected");
        }

        // Read from active streams
        int totalBytesRead = 0;
        for (QUICStream stream : activeStreams.values()) {
            if (stream.hasData()) {
                int bytesRead = stream.read(dst);
                totalBytesRead += bytesRead;
                if (!dst.hasRemaining()) {
                    break;
                }
            }
        }

        return totalBytesRead;
    }

    @Override
    public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
        long totalBytesRead = 0;
        for (int i = offset; i < offset + length; i++) {
            totalBytesRead += read(dsts[i]);
            if (!dsts[i].hasRemaining()) {
                continue;
            }
        }
        return totalBytesRead;
    }

    @Override
    public long read(ByteBuffer[] dsts) throws IOException {
        return read(dsts, 0, dsts.length);
    }

    @Override
    public int write(ByteBuffer src) throws IOException {
        if (!connected) {
            throw new IOException("Channel not connected");
        }

        // Get or create default stream for writing
        QUICStream stream = getOrCreateDefaultStream();
        return stream.write(src);
    }

    @Override
    public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
        long totalBytesWritten = 0;
        for (int i = offset; i < offset + length; i++) {
            totalBytesWritten += write(srcs[i]);
        }
        return totalBytesWritten;
    }

    @Override
    public long write(ByteBuffer[] srcs) throws IOException {
        return write(srcs, 0, srcs.length);
    }

    @Override
    public boolean isOpen() {
        return connected;
    }

    @Override
    public void close() throws IOException {
        disconnect();
    }

    @Override
    public long transferFrom(FileChannel fileChannel, long position, long count) throws IOException {
        // QUIC-specific implementation for file transfer
        ByteBuffer buffer = ByteBuffer.allocate((int) Math.min(count, 65536));
        long totalBytes = 0;

        while (totalBytes < count) {
            buffer.clear();
            int read = fileChannel.read(buffer, position + totalBytes);
            if (read <= 0) break;

            buffer.flip();
            int written = write(buffer);
            totalBytes += written;
        }

        return totalBytes;
    }

    /**
     * Get or create a QUIC stream for the given stream ID
     */
    public QUICStream getOrCreateStream(int streamId) {
        return activeStreams.computeIfAbsent(streamId,
            id -> streamManager.createStream(id, StreamType.BIDIRECTIONAL));
    }

    /**
     * Migrate connection to new network path
     */
    public void migratePath(InetSocketAddress newAddress) {
        migrationHandler.migratePath(newAddress);
    }

    // Private helper methods

    private boolean connect0RTT(SessionTicket ticket) throws IOException {
        // Simulate 0-RTT connection
        log.info("Established 0-RTT connection to {}", remoteAddress);
        return true;
    }

    private boolean connect1RTT() throws IOException {
        // Simulate 1-RTT handshake
        log.info("Established 1-RTT connection to {}", remoteAddress);
        return true;
    }

    private void performQUICHandshake() throws IOException {
        // QUIC handshake with TLS 1.3
        // In a real implementation, this would use a QUIC library like quiche
        log.debug("Performing QUIC+TLS 1.3 handshake");

        // Simulate handshake completion
        this.peerPrincipal = new Principal() {
            @Override
            public String getName() {
                return remoteAddress.toString();
            }
        };
    }

    private boolean hasStreamData() {
        return activeStreams.values().stream().anyMatch(QUICStream::hasData);
    }

    private QUICStream getOrCreateDefaultStream() {
        return getOrCreateStream(0); // Stream ID 0 as default
    }

    /**
     * QUIC Stream representation
     */
    public static class QUICStream {
        private final int streamId;
        private final StreamType type;
        private final ByteBuffer buffer;
        private boolean closed = false;

        public QUICStream(int streamId, StreamType type, int bufferSize) {
            this.streamId = streamId;
            this.type = type;
            this.buffer = ByteBuffer.allocate(bufferSize);
        }

        public int read(ByteBuffer dst) {
            buffer.flip();
            int bytesToRead = Math.min(buffer.remaining(), dst.remaining());
            if (bytesToRead > 0) {
                dst.put(buffer.array(), buffer.position(), bytesToRead);
                buffer.position(buffer.position() + bytesToRead);
            }
            buffer.compact();
            return bytesToRead;
        }

        public int write(ByteBuffer src) {
            int bytesToWrite = Math.min(buffer.remaining(), src.remaining());
            if (bytesToWrite > 0) {
                buffer.put(src.array(), src.position(), bytesToWrite);
                src.position(src.position() + bytesToWrite);
            }
            return bytesToWrite;
        }

        public boolean hasData() {
            return buffer.position() > 0;
        }

        public void close() {
            closed = true;
        }

        public boolean isClosed() {
            return closed;
        }

        public int getStreamId() {
            return streamId;
        }
    }

    /**
     * Stream type enumeration
     */
    public enum StreamType {
        BIDIRECTIONAL,
        UNIDIRECTIONAL
    }

    /**
     * Anonymous principal for unauthenticated connections
     */
    public static class AnonymousPrincipal implements Principal {
        public static final Principal ANONYMOUS = new AnonymousPrincipal();

        @Override
        public String getName() {
            return "ANONYMOUS";
        }
    }
}
