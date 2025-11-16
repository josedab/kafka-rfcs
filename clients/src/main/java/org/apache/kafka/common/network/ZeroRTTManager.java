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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages 0-RTT (Zero Round Trip Time) session resumption for QUIC connections.
 * Caches session tickets to enable instant reconnection without handshake overhead.
 */
public class ZeroRTTManager {
    private static final Logger log = LoggerFactory.getLogger(ZeroRTTManager.class);

    private final Map<String, SessionTicket> sessionCache;
    private final QUICConfig config;
    private final boolean zeroRTTEnabled;

    public ZeroRTTManager(QUICConfig config) {
        this.config = config;
        this.zeroRTTEnabled = config.zeroRTTEnabled();
        this.sessionCache = new ConcurrentHashMap<>();
    }

    /**
     * Get a cached session ticket for the given broker
     */
    public SessionTicket getSessionTicket(String brokerId) {
        if (!zeroRTTEnabled) {
            return null;
        }

        SessionTicket ticket = sessionCache.get(brokerId);

        if (ticket != null && ticket.isExpired()) {
            log.debug("Session ticket for {} expired, removing from cache", brokerId);
            sessionCache.remove(brokerId);
            return null;
        }

        if (ticket != null) {
            log.debug("Found valid session ticket for {}", brokerId);
        }

        return ticket;
    }

    /**
     * Save a session ticket for future 0-RTT connections
     */
    public void saveSessionTicket(String brokerId) {
        if (!zeroRTTEnabled) {
            return;
        }

        // Create a new session ticket
        SessionTicket ticket = new SessionTicket(
            brokerId,
            System.currentTimeMillis(),
            config.idleTimeoutMs()
        );

        sessionCache.put(brokerId, ticket);
        log.info("Saved session ticket for {} (0-RTT enabled for future connections)", brokerId);
    }

    /**
     * Clear all cached session tickets
     */
    public void clearCache() {
        sessionCache.clear();
        log.info("Cleared all session tickets from cache");
    }

    /**
     * Remove a specific session ticket
     */
    public void removeSessionTicket(String brokerId) {
        sessionCache.remove(brokerId);
        log.debug("Removed session ticket for {}", brokerId);
    }

    /**
     * Get the size of the session cache
     */
    public int getCacheSize() {
        return sessionCache.size();
    }

    /**
     * Check if 0-RTT is enabled
     */
    public boolean isZeroRTTEnabled() {
        return zeroRTTEnabled;
    }
}
