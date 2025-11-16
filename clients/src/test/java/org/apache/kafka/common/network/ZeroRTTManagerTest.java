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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for ZeroRTTManager
 */
public class ZeroRTTManagerTest {

    private QUICConfig config;
    private ZeroRTTManager zeroRTTManager;

    @BeforeEach
    public void setUp() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_ZERO_RTT_ENABLED_CONFIG, true);
        configs.put(QUICConfig.QUIC_IDLE_TIMEOUT_MS_CONFIG, 30000);
        config = new QUICConfig(configs);
        zeroRTTManager = new ZeroRTTManager(config);
    }

    @Test
    public void testSaveAndRetrieveSessionTicket() {
        String brokerId = "broker-1";

        // Save session ticket
        zeroRTTManager.saveSessionTicket(brokerId);

        // Retrieve session ticket
        SessionTicket ticket = zeroRTTManager.getSessionTicket(brokerId);
        assertNotNull(ticket);
        assertEquals(brokerId, ticket.getBrokerId());
        assertFalse(ticket.isExpired());
    }

    @Test
    public void testNoSessionTicketWhenDisabled() {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_ZERO_RTT_ENABLED_CONFIG, false);
        QUICConfig disabledConfig = new QUICConfig(configs);
        ZeroRTTManager disabledManager = new ZeroRTTManager(disabledConfig);

        String brokerId = "broker-1";
        disabledManager.saveSessionTicket(brokerId);

        SessionTicket ticket = disabledManager.getSessionTicket(brokerId);
        assertNull(ticket);
    }

    @Test
    public void testExpiredSessionTicketRemoved() throws InterruptedException {
        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_ZERO_RTT_ENABLED_CONFIG, true);
        configs.put(QUICConfig.QUIC_IDLE_TIMEOUT_MS_CONFIG, 100); // Very short timeout
        QUICConfig shortTimeoutConfig = new QUICConfig(configs);
        ZeroRTTManager manager = new ZeroRTTManager(shortTimeoutConfig);

        String brokerId = "broker-1";
        manager.saveSessionTicket(brokerId);

        // Wait for expiration
        Thread.sleep(150);

        SessionTicket ticket = manager.getSessionTicket(brokerId);
        assertNull(ticket);
    }

    @Test
    public void testClearCache() {
        String broker1 = "broker-1";
        String broker2 = "broker-2";

        zeroRTTManager.saveSessionTicket(broker1);
        zeroRTTManager.saveSessionTicket(broker2);

        assertEquals(2, zeroRTTManager.getCacheSize());

        zeroRTTManager.clearCache();

        assertEquals(0, zeroRTTManager.getCacheSize());
        assertNull(zeroRTTManager.getSessionTicket(broker1));
        assertNull(zeroRTTManager.getSessionTicket(broker2));
    }

    @Test
    public void testRemoveSessionTicket() {
        String brokerId = "broker-1";

        zeroRTTManager.saveSessionTicket(brokerId);
        assertNotNull(zeroRTTManager.getSessionTicket(brokerId));

        zeroRTTManager.removeSessionTicket(brokerId);
        assertNull(zeroRTTManager.getSessionTicket(brokerId));
    }

    @Test
    public void testIsZeroRTTEnabled() {
        assertTrue(zeroRTTManager.isZeroRTTEnabled());

        Map<String, Object> configs = new HashMap<>();
        configs.put(QUICConfig.QUIC_ZERO_RTT_ENABLED_CONFIG, false);
        QUICConfig disabledConfig = new QUICConfig(configs);
        ZeroRTTManager disabledManager = new ZeroRTTManager(disabledConfig);

        assertFalse(disabledManager.isZeroRTTEnabled());
    }

    @Test
    public void testMultipleBrokers() {
        for (int i = 0; i < 10; i++) {
            zeroRTTManager.saveSessionTicket("broker-" + i);
        }

        assertEquals(10, zeroRTTManager.getCacheSize());

        for (int i = 0; i < 10; i++) {
            SessionTicket ticket = zeroRTTManager.getSessionTicket("broker-" + i);
            assertNotNull(ticket);
            assertEquals("broker-" + i, ticket.getBrokerId());
        }
    }
}
