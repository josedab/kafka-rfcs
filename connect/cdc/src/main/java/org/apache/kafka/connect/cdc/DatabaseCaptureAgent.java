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
package org.apache.kafka.connect.cdc;

import org.apache.kafka.connect.cdc.config.CaptureConfiguration;
import org.apache.kafka.connect.cdc.schema.SchemaTracker;

import java.sql.Connection;

/**
 * Base class for database-specific CDC capture agents.
 * Each database type (MySQL, PostgreSQL, etc.) has its own implementation.
 */
public abstract class DatabaseCaptureAgent {
    protected final Connection connection;
    protected final CaptureConfiguration config;
    protected final ChangeEventProducer producer;
    protected final SchemaTracker schemaTracker;

    protected DatabaseCaptureAgent(
            Connection connection,
            CaptureConfiguration config,
            ChangeEventProducer producer,
            SchemaTracker schemaTracker) {
        this.connection = connection;
        this.config = config;
        this.producer = producer;
        this.schemaTracker = schemaTracker;
    }

    /**
     * Start capturing changes from the database.
     */
    public abstract void startCapture() throws Exception;

    /**
     * Stop capturing changes.
     */
    public abstract void stopCapture() throws Exception;

    /**
     * Get the current position in the change stream.
     */
    public abstract CapturePosition getCurrentPosition();

    /**
     * Seek to a specific position in the change stream.
     */
    public abstract void seekToPosition(CapturePosition position) throws Exception;

    /**
     * Check if the agent is connected to the database.
     */
    public abstract boolean isDatabaseConnected();

    /**
     * Get the current head position of the database.
     */
    public abstract CapturePosition getDatabaseHead();
}
