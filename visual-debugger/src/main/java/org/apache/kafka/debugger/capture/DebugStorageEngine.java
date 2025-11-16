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
package org.apache.kafka.debugger.capture;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Map;

/**
 * Storage engine for debugging data using ClickHouse or compatible time-series database
 */
public class DebugStorageEngine {
    private final Connection connection;
    private final ObjectMapper objectMapper;
    private final String storageType;

    public DebugStorageEngine(Map<String, Object> config) {
        this.storageType = config.getOrDefault("storage.type", "clickhouse").toString();
        this.objectMapper = new ObjectMapper();

        String url = config.getOrDefault("storage.url", "jdbc:clickhouse://localhost:8123/default").toString();

        try {
            this.connection = DriverManager.getConnection(url);
            createSchema();
        } catch (SQLException e) {
            throw new RuntimeException("Failed to initialize debug storage", e);
        }
    }

    public void createSchema() {
        String createMessagesTable = """
            CREATE TABLE IF NOT EXISTS debug_messages (
                message_id String,
                timestamp DateTime64(3),
                topic String,
                partition Int32,
                offset Int64,
                key String,
                value String,
                headers String,
                producer_id String,
                parent_id Nullable(String),
                consumer_group Nullable(String),
                application_id String,
                stack_trace Array(String),
                event_type String
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMM(timestamp)
            ORDER BY (topic, partition, timestamp)
            TTL timestamp + INTERVAL 30 DAY
        """;

        String createEventsTable = """
            CREATE TABLE IF NOT EXISTS debug_events (
                event_id String,
                timestamp DateTime64(3),
                event_type String,
                message_id Nullable(String),
                topic String,
                partition Int32,
                offset Int64,
                consumer_group Nullable(String),
                application_id String,
                metadata String
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMM(timestamp)
            ORDER BY (timestamp, event_type)
            TTL timestamp + INTERVAL 30 DAY
        """;

        try (PreparedStatement stmt = connection.prepareStatement(createMessagesTable)) {
            stmt.execute();
        } catch (SQLException e) {
            System.err.println("Failed to create debug_messages table: " + e.getMessage());
        }

        try (PreparedStatement stmt = connection.prepareStatement(createEventsTable)) {
            stmt.execute();
        } catch (SQLException e) {
            System.err.println("Failed to create debug_events table: " + e.getMessage());
        }
    }

    public void storeMessage(CapturedMessage message) {
        String sql = """
            INSERT INTO debug_messages
            (message_id, timestamp, topic, partition, key, value, headers,
             producer_id, parent_id, application_id, stack_trace, event_type)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'produce')
        """;

        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, message.getId());
            stmt.setLong(2, message.getTimestamp());
            stmt.setString(3, message.getTopic());
            stmt.setInt(4, message.getPartition() != null ? message.getPartition() : -1);
            stmt.setString(5, serializeObject(message.getKey()));
            stmt.setString(6, serializeObject(message.getValue()));
            stmt.setString(7, serializeObject(message.getHeaders()));
            stmt.setString(8, message.getProducerId());
            stmt.setString(9, message.getParentId());
            stmt.setString(10, message.getContext().getOrDefault("applicationId", "unknown").toString());
            stmt.setObject(11, message.getStackTrace());
            stmt.execute();
        } catch (SQLException e) {
            System.err.println("Failed to store message: " + e.getMessage());
        }
    }

    public void storeConsumptionEvent(ConsumptionEvent event) {
        String sql = """
            INSERT INTO debug_events
            (event_id, timestamp, event_type, message_id, topic, partition, offset,
             consumer_group, application_id, metadata)
            VALUES (?, ?, 'consume', ?, ?, ?, ?, ?, ?, ?)
        """;

        try (PreparedStatement stmt = connection.prepareStatement(sql)) {
            stmt.setString(1, java.util.UUID.randomUUID().toString());
            stmt.setLong(2, event.getTimestamp());
            stmt.setString(3, event.getMessageId());
            stmt.setString(4, event.getTopic());
            stmt.setInt(5, event.getPartition());
            stmt.setLong(6, event.getOffset());
            stmt.setString(7, event.getConsumerGroupId());
            stmt.setString(8, event.getApplicationId());
            stmt.setString(9, "{}");
            stmt.execute();
        } catch (SQLException e) {
            System.err.println("Failed to store consumption event: " + e.getMessage());
        }
    }

    public void storeAckEvent(Object ackEvent) {
        // Store acknowledgement event
        // Implementation details omitted for brevity
    }

    public void storeCommitEvent(Object commitEvent) {
        // Store commit event
        // Implementation details omitted for brevity
    }

    private String serializeObject(Object obj) {
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (Exception e) {
            return String.valueOf(obj);
        }
    }

    public void close() {
        try {
            if (connection != null && !connection.isClosed()) {
                connection.close();
            }
        } catch (SQLException e) {
            System.err.println("Error closing storage connection: " + e.getMessage());
        }
    }
}
