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

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Test for ChangeEvent.
 */
public class ChangeEventTest {

    @Test
    public void testChangeEventCreation() {
        Map<String, Object> after = new HashMap<>();
        after.put("id", 1);
        after.put("name", "John Doe");

        ChangeEvent event = new ChangeEvent(
            ChangeType.INSERT,
            "testdb",
            "users",
            null,
            after,
            System.currentTimeMillis(),
            "position-123"
        );

        assertEquals(ChangeType.INSERT, event.getOperation());
        assertEquals("testdb", event.getDatabase());
        assertEquals("users", event.getTableName());
        assertNull(event.getBefore());
        assertNotNull(event.getAfter());
        assertEquals(1, event.getAfter().get("id"));
        assertEquals("John Doe", event.getAfter().get("name"));
    }

    @Test
    public void testChangeEventWithTransaction() {
        Map<String, Object> after = new HashMap<>();
        after.put("id", 1);

        ChangeEvent event = new ChangeEvent(
            ChangeType.INSERT,
            "testdb",
            "users",
            null,
            after,
            System.currentTimeMillis(),
            "position-123"
        );

        event.setTransactionId("tx-456");
        event.setTransactionEventNumber(1);

        assertEquals("tx-456", event.getTransactionId());
        assertEquals(1, event.getTransactionEventNumber());
    }

    @Test
    public void testUpdateEvent() {
        Map<String, Object> before = new HashMap<>();
        before.put("id", 1);
        before.put("name", "John Doe");

        Map<String, Object> after = new HashMap<>();
        after.put("id", 1);
        after.put("name", "Jane Doe");

        ChangeEvent event = new ChangeEvent(
            ChangeType.UPDATE,
            "testdb",
            "users",
            before,
            after,
            System.currentTimeMillis(),
            "position-123"
        );

        assertEquals(ChangeType.UPDATE, event.getOperation());
        assertNotNull(event.getBefore());
        assertNotNull(event.getAfter());
        assertEquals("John Doe", event.getBefore().get("name"));
        assertEquals("Jane Doe", event.getAfter().get("name"));
    }

    @Test
    public void testDeleteEvent() {
        Map<String, Object> before = new HashMap<>();
        before.put("id", 1);
        before.put("name", "John Doe");

        ChangeEvent event = new ChangeEvent(
            ChangeType.DELETE,
            "testdb",
            "users",
            before,
            null,
            System.currentTimeMillis(),
            "position-123"
        );

        assertEquals(ChangeType.DELETE, event.getOperation());
        assertNotNull(event.getBefore());
        assertNull(event.getAfter());
    }
}
