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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Manages QUIC stream multiplexing and stream pooling.
 * Handles stream creation, reuse, and lifecycle management.
 */
public class QUICStreamManager {
    private static final Logger log = LoggerFactory.getLogger(QUICStreamManager.class);

    private final QUICConfig config;
    private final Queue<QUICTransportLayer.QUICStream> availableStreams;
    private final AtomicInteger activeStreamCount;
    private final int maxStreamsPerConnection;
    private final int streamBufferSize;

    public QUICStreamManager(QUICConfig config) {
        this.config = config;
        this.maxStreamsPerConnection = config.maxStreamsPerConnection();
        this.streamBufferSize = config.streamFlowControlWindow();
        this.availableStreams = new ConcurrentLinkedQueue<>();
        this.activeStreamCount = new AtomicInteger(0);
    }

    /**
     * Create a new QUIC stream
     */
    public QUICTransportLayer.QUICStream createStream(int streamId,
                                                       QUICTransportLayer.StreamType type) {
        if (activeStreamCount.get() >= maxStreamsPerConnection) {
            log.warn("Maximum stream limit reached: {}", maxStreamsPerConnection);
            // Try to recycle a stream
            QUICTransportLayer.QUICStream recycled = tryRecycleStream();
            if (recycled != null) {
                return recycled;
            }
            throw new IllegalStateException("Cannot create more streams, limit reached");
        }

        QUICTransportLayer.QUICStream stream = new QUICTransportLayer.QUICStream(
            streamId, type, streamBufferSize
        );
        activeStreamCount.incrementAndGet();
        log.debug("Created new QUIC stream: {} (type: {})", streamId, type);
        return stream;
    }

    /**
     * Borrow a stream from the pool or create a new one
     */
    public QUICTransportLayer.QUICStream borrowStream() {
        QUICTransportLayer.QUICStream stream = availableStreams.poll();

        if (stream == null && canCreateMore()) {
            int streamId = activeStreamCount.get();
            stream = createStream(streamId, QUICTransportLayer.StreamType.BIDIRECTIONAL);
        }

        return stream;
    }

    /**
     * Return a stream to the pool for reuse
     */
    public void returnStream(QUICTransportLayer.QUICStream stream) {
        if (stream != null && !stream.isClosed()) {
            // Reset stream state
            availableStreams.offer(stream);
            log.debug("Returned stream {} to pool", stream.getStreamId());
        } else if (stream != null) {
            // Stream is closed, reduce active count
            activeStreamCount.decrementAndGet();
            log.debug("Closed stream {} removed from pool", stream.getStreamId());
        }
    }

    /**
     * Check if more streams can be created
     */
    public boolean canCreateMore() {
        return activeStreamCount.get() < maxStreamsPerConnection;
    }

    /**
     * Get the number of active streams
     */
    public int getActiveStreamCount() {
        return activeStreamCount.get();
    }

    /**
     * Get the number of available streams in the pool
     */
    public int getAvailableStreamCount() {
        return availableStreams.size();
    }

    /**
     * Try to recycle an existing stream
     */
    private QUICTransportLayer.QUICStream tryRecycleStream() {
        QUICTransportLayer.QUICStream stream = availableStreams.poll();
        if (stream != null) {
            log.debug("Recycled stream {}", stream.getStreamId());
        }
        return stream;
    }

    /**
     * Close all streams and clean up resources
     */
    public void close() {
        QUICTransportLayer.QUICStream stream;
        while ((stream = availableStreams.poll()) != null) {
            stream.close();
        }
        activeStreamCount.set(0);
        log.info("Stream manager closed");
    }
}
