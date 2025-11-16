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

import org.apache.kafka.common.protocol.ApiKeys;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * Handles Kafka protocol requests over QUIC streams.
 * Maps different request types to appropriate QUIC stream types.
 */
public class QUICRequestHandler {
    private static final Logger log = LoggerFactory.getLogger(QUICRequestHandler.class);

    private final QUICTransportLayer transportLayer;
    private final QUICStreamManager streamManager;

    public QUICRequestHandler(QUICTransportLayer transportLayer, QUICStreamManager streamManager) {
        this.transportLayer = transportLayer;
        this.streamManager = streamManager;
    }

    /**
     * Handle a request based on its API key
     */
    public void handleRequest(Request request) throws IOException {
        ApiKeys apiKey = request.getApiKey();

        switch (apiKey) {
            case PRODUCE:
                handleProduceRequest(request);
                break;

            case FETCH:
                handleFetchRequest(request);
                break;

            case METADATA:
            case LIST_OFFSETS:
            case OFFSET_COMMIT:
            case OFFSET_FETCH:
                handleMetadataRequest(request);
                break;

            case FIND_COORDINATOR:
            case JOIN_GROUP:
            case SYNC_GROUP:
            case HEARTBEAT:
            case LEAVE_GROUP:
                handleCoordinatorRequest(request);
                break;

            default:
                handleGenericRequest(request);
                break;
        }
    }

    /**
     * Handle PRODUCE requests using unidirectional streams
     */
    private void handleProduceRequest(Request request) throws IOException {
        log.debug("Handling PRODUCE request on QUIC unidirectional stream");

        // Use unidirectional stream for produce (fire and forget with acks)
        QUICTransportLayer.QUICStream stream = streamManager.borrowStream();
        try {
            ByteBuffer data = request.serialize();
            stream.write(data);
            log.debug("Wrote PRODUCE request to stream {}", stream.getStreamId());
        } finally {
            streamManager.returnStream(stream);
        }
    }

    /**
     * Handle FETCH requests using bidirectional streams
     */
    private void handleFetchRequest(Request request) throws IOException {
        log.debug("Handling FETCH request on QUIC bidirectional stream");

        // Use bidirectional stream for fetch (request-response)
        QUICTransportLayer.QUICStream stream = streamManager.borrowStream();
        try {
            ByteBuffer data = request.serialize();
            stream.write(data);

            // Response will be read from the same stream
            log.debug("Wrote FETCH request to stream {}, awaiting response", stream.getStreamId());
        } finally {
            streamManager.returnStream(stream);
        }
    }

    /**
     * Handle metadata requests on control stream
     */
    private void handleMetadataRequest(Request request) throws IOException {
        log.debug("Handling METADATA request on QUIC control stream");

        // Use dedicated control stream (stream 0) for metadata
        QUICTransportLayer.QUICStream controlStream = transportLayer.getOrCreateStream(0);
        ByteBuffer data = request.serialize();
        controlStream.write(data);
        log.debug("Wrote METADATA request to control stream");
    }

    /**
     * Handle coordinator requests
     */
    private void handleCoordinatorRequest(Request request) throws IOException {
        log.debug("Handling coordinator request: {}", request.getApiKey());

        // Use bidirectional stream for coordinator operations
        QUICTransportLayer.QUICStream stream = streamManager.borrowStream();
        try {
            ByteBuffer data = request.serialize();
            stream.write(data);
            log.debug("Wrote {} request to stream {}", request.getApiKey(), stream.getStreamId());
        } finally {
            streamManager.returnStream(stream);
        }
    }

    /**
     * Handle generic requests
     */
    private void handleGenericRequest(Request request) throws IOException {
        log.debug("Handling generic request: {}", request.getApiKey());

        QUICTransportLayer.QUICStream stream = streamManager.borrowStream();
        try {
            ByteBuffer data = request.serialize();
            stream.write(data);
            log.debug("Wrote {} request to stream {}", request.getApiKey(), stream.getStreamId());
        } finally {
            streamManager.returnStream(stream);
        }
    }

    /**
     * Simple request wrapper
     */
    public static class Request {
        private final ApiKeys apiKey;
        private final ByteBuffer payload;

        public Request(ApiKeys apiKey, ByteBuffer payload) {
            this.apiKey = apiKey;
            this.payload = payload;
        }

        public ApiKeys getApiKey() {
            return apiKey;
        }

        public ByteBuffer serialize() {
            return payload.duplicate();
        }
    }
}
