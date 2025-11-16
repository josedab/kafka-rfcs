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

import java.net.InetSocketAddress;

/**
 * Handles QUIC connection migration for seamless network path changes.
 * Supports scenarios like WiFi to cellular transitions without connection loss.
 */
public class ConnectionMigrationHandler {
    private static final Logger log = LoggerFactory.getLogger(ConnectionMigrationHandler.class);

    private InetSocketAddress currentAddress;
    private InetSocketAddress newAddress;
    private boolean migrating = false;
    private long migrationStartTime;
    private static final long MIGRATION_TIMEOUT_MS = 30000; // 30 seconds

    /**
     * Initiate connection migration to a new network path
     */
    public void migratePath(InetSocketAddress newAddress) {
        if (migrating) {
            log.warn("Migration already in progress, ignoring new migration request");
            return;
        }

        this.newAddress = newAddress;
        this.migrating = true;
        this.migrationStartTime = System.currentTimeMillis();

        log.info("Starting connection migration from {} to {}", currentAddress, newAddress);

        // Simulate path validation
        performPathValidation();
    }

    /**
     * Check if a migration is currently in progress
     */
    public boolean isMigrating() {
        if (migrating && System.currentTimeMillis() - migrationStartTime > MIGRATION_TIMEOUT_MS) {
            log.warn("Migration timeout, reverting to original path");
            migrating = false;
            newAddress = null;
        }
        return migrating;
    }

    /**
     * Complete the migration process
     */
    public void completeMigration() {
        if (!migrating) {
            return;
        }

        this.currentAddress = this.newAddress;
        this.newAddress = null;
        this.migrating = false;

        log.info("Connection migration completed to {}", currentAddress);
    }

    /**
     * Cancel an ongoing migration
     */
    public void cancelMigration() {
        if (migrating) {
            log.info("Cancelling migration to {}", newAddress);
            this.newAddress = null;
            this.migrating = false;
        }
    }

    /**
     * Get the current connection address
     */
    public InetSocketAddress getCurrentAddress() {
        return currentAddress;
    }

    /**
     * Set the initial connection address
     */
    public void setCurrentAddress(InetSocketAddress address) {
        this.currentAddress = address;
    }

    /**
     * Perform QUIC path validation
     */
    private void performPathValidation() {
        // In a real implementation, this would send PATH_CHALLENGE frames
        // and wait for PATH_RESPONSE frames to validate the new path
        log.debug("Performing path validation for {}", newAddress);

        // Simulate successful validation
        completeMigration();
    }

    /**
     * Handle network change events (e.g., WiFi to cellular)
     */
    public void handleNetworkChange(InetSocketAddress newAddress) {
        log.info("Network change detected, migrating connection");
        migratePath(newAddress);
    }

    /**
     * Get migration progress in milliseconds
     */
    public long getMigrationDuration() {
        if (!migrating) {
            return 0;
        }
        return System.currentTimeMillis() - migrationStartTime;
    }
}
