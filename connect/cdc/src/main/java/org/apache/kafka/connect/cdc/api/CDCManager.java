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
package org.apache.kafka.connect.cdc.api;

import org.apache.kafka.connect.cdc.CapturePosition;
import org.apache.kafka.connect.cdc.ChangeEventProducer;
import org.apache.kafka.connect.cdc.DatabaseCaptureAgent;
import org.apache.kafka.connect.cdc.config.CaptureConfiguration;
import org.apache.kafka.connect.cdc.monitoring.CDCMonitor;
import org.apache.kafka.connect.cdc.mysql.MySQLCaptureAgent;
import org.apache.kafka.connect.cdc.postgres.PostgreSQLCaptureAgent;
import org.apache.kafka.connect.cdc.schema.SchemaTracker;
import org.apache.kafka.connect.cdc.snapshot.SnapshotManager;
import org.apache.kafka.connect.cdc.snapshot.SnapshotRequest;

import java.sql.Connection;
import java.sql.DriverManager;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manager for CDC sources and agents.
 */
public class CDCManager {
    private final Map<String, DatabaseCaptureAgent> agents;
    private final Map<String, CDCSource> sources;
    private final CDCMonitor monitor;

    public CDCManager() {
        this.agents = new ConcurrentHashMap<>();
        this.sources = new ConcurrentHashMap<>();
        this.monitor = new CDCMonitor();
    }

    /**
     * Create a new CDC source.
     */
    public CDCSource createSource(
            String name,
            DatabaseType databaseType,
            CaptureConfiguration connectionConfig,
            CaptureConfiguration captureConfig) throws Exception {

        CDCSource source = new CDCSource(name, databaseType, connectionConfig);
        sources.put(source.getId(), source);

        // Create database connection
        Connection connection = createConnection(databaseType, connectionConfig);

        // Create producer
        ChangeEventProducer producer = new ChangeEventProducer(null, "cdc");

        // Create schema tracker
        SchemaTracker schemaTracker = new SchemaTracker();

        // Create agent based on database type
        DatabaseCaptureAgent agent;
        switch (databaseType) {
            case MYSQL:
                agent = new MySQLCaptureAgent(connection, captureConfig, producer, schemaTracker);
                break;
            case POSTGRESQL:
                agent = new PostgreSQLCaptureAgent(connection, captureConfig, producer, schemaTracker);
                break;
            default:
                throw new IllegalArgumentException("Unsupported database type: " + databaseType);
        }

        agents.put(source.getId(), agent);

        // Set up monitoring
        monitor.monitorCDC(source.getId(), agent);

        return source;
    }

    /**
     * Start capturing changes for a source.
     */
    public void startCapture(String sourceId) throws Exception {
        DatabaseCaptureAgent agent = agents.get(sourceId);
        if (agent != null) {
            agent.startCapture();
        }
    }

    /**
     * Stop capturing changes for a source.
     */
    public void stopCapture(String sourceId) throws Exception {
        DatabaseCaptureAgent agent = agents.get(sourceId);
        if (agent != null) {
            agent.stopCapture();
        }
    }

    /**
     * Get an agent by source ID.
     */
    public DatabaseCaptureAgent getAgent(String sourceId) {
        return agents.get(sourceId);
    }

    /**
     * Create a snapshot for a source.
     */
    public SnapshotJob createSnapshot(String sourceId, SnapshotRequest request) {
        // Create and start snapshot job
        return new SnapshotJob(sourceId, request);
    }

    /**
     * Seek to a specific position in the change stream.
     */
    public void seekToPosition(String sourceId, CapturePosition position) throws Exception {
        DatabaseCaptureAgent agent = agents.get(sourceId);
        if (agent != null) {
            agent.seekToPosition(position);
        }
    }

    private Connection createConnection(DatabaseType type, CaptureConfiguration config) throws Exception {
        String url;
        switch (type) {
            case MYSQL:
                url = String.format("jdbc:mysql://%s:%d/%s",
                    config.getHostname(), config.getPort(), config.getDatabase());
                break;
            case POSTGRESQL:
                url = String.format("jdbc:postgresql://%s:%d/%s",
                    config.getHostname(), config.getPort(), config.getDatabase());
                break;
            default:
                throw new IllegalArgumentException("Unsupported database type: " + type);
        }

        return DriverManager.getConnection(url, config.getUsername(), config.getPassword());
    }

    /**
     * Database types supported by CDC.
     */
    public enum DatabaseType {
        MYSQL,
        POSTGRESQL,
        ORACLE,
        SQL_SERVER
    }
}
