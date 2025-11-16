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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for QUICStreamManager
 */
public class QUICStreamManagerTest {

    private QUICConfig config;
    private QUICStreamManager streamManager;

    @BeforeEach
    public void setUp() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_STREAMS_PER_CONNECTION_CONFIG, 10);
        configs.put(QUICConfig.QUIC_STREAM_FLOW_CONTROL_WINDOW_CONFIG, 1048576);
        config = new QUICConfig(configs);
        streamManager = new QUICStreamManager(config);
    }

    @AfterEach
    public void tearDown() {
        if (streamManager != null) {
            streamManager.close();
        }
    }

    @Test
    public void testCreateStream() {
        QUICTransportLayer.QUICStream stream = streamManager.createStream(
            1, QUICTransportLayer.StreamType.BIDIRECTIONAL
        );

        assertNotNull(stream);
        assertEquals(1, stream.getStreamId());
        assertEquals(1, streamManager.getActiveStreamCount());
    }

    @Test
    public void testBorrowAndReturnStream() {
        QUICTransportLayer.QUICStream stream = streamManager.borrowStream();
        assertNotNull(stream);

        int activeCount = streamManager.getActiveStreamCount();
        streamManager.returnStream(stream);

        assertEquals(1, streamManager.getAvailableStreamCount());
    }

    @Test
    public void testMaxStreamsLimit() {
        // Create streams up to the limit
        for (int i = 0; i < 10; i++) {
            streamManager.createStream(i, QUICTransportLayer.StreamType.BIDIRECTIONAL);
        }

        assertEquals(10, streamManager.getActiveStreamCount());

        // Attempt to create one more stream should throw exception
        assertThrows(IllegalStateException.class, () -> {
            streamManager.createStream(11, QUICTransportLayer.StreamType.BIDIRECTIONAL);
        });
    }

    @Test
    public void testCanCreateMore() {
        assertTrue(streamManager.canCreateMore());

        // Create streams up to the limit
        for (int i = 0; i < 10; i++) {
            streamManager.createStream(i, QUICTransportLayer.StreamType.BIDIRECTIONAL);
        }

        assertFalse(streamManager.canCreateMore());
    }

    @Test
    public void testStreamRecycling() {
        // Create a stream
        QUICTransportLayer.QUICStream stream1 = streamManager.borrowStream();
        assertNotNull(stream1);

        // Return it to the pool
        streamManager.returnStream(stream1);
        assertEquals(1, streamManager.getAvailableStreamCount());

        // Borrow again, should get a stream from the pool
        QUICTransportLayer.QUICStream stream2 = streamManager.borrowStream();
        assertNotNull(stream2);
        assertEquals(0, streamManager.getAvailableStreamCount());
    }

    @Test
    public void testClosedStreamNotReturned() {
        QUICTransportLayer.QUICStream stream = streamManager.borrowStream();
        int initialActiveCount = streamManager.getActiveStreamCount();

        // Close the stream
        stream.close();

        // Return closed stream
        streamManager.returnStream(stream);

        // Active count should decrease
        assertEquals(initialActiveCount - 1, streamManager.getActiveStreamCount());
        // Should not be added to available pool
        assertEquals(0, streamManager.getAvailableStreamCount());
    }

    @Test
    public void testClose() {
        // Create some streams
        for (int i = 0; i < 5; i++) {
            QUICTransportLayer.QUICStream stream = streamManager.borrowStream();
            streamManager.returnStream(stream);
        }

        assertTrue(streamManager.getActiveStreamCount() > 0);
        streamManager.close();

        assertEquals(0, streamManager.getActiveStreamCount());
        assertEquals(0, streamManager.getAvailableStreamCount());
    }
}
