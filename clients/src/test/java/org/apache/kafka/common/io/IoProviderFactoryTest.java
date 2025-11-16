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
package org.apache.kafka.common.io;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for IoProviderFactory.
 */
public class IoProviderFactoryTest {

    @Test
    public void testCreateNioProvider() {
        IoProvider provider = IoProviderFactory.createProvider("nio");
        assertNotNull(provider);
        assertEquals("NIO", provider.name());
        assertTrue(provider.isAvailable());
        assertEquals(0, provider.priority());
        assertNull(provider.unavailabilityReason());
    }

    @Test
    public void testCreateAutoProvider() {
        IoProvider provider = IoProviderFactory.createProvider("auto");
        assertNotNull(provider);
        assertTrue(provider.isAvailable());
        // Should select the highest priority available provider
        assertTrue(provider.priority() >= 0);
    }

    @Test
    public void testNioProviderAlwaysAvailable() {
        NioProvider provider = new NioProvider();
        assertTrue(provider.isAvailable());
        assertNull(provider.unavailabilityReason());
        assertEquals("NIO", provider.name());
    }

    @Test
    public void testProviderSelection() {
        // Test with null (should default to auto)
        IoProvider provider1 = IoProviderFactory.createProvider(null);
        assertNotNull(provider1);
        assertTrue(provider1.isAvailable());

        // Test with unknown provider (should fall back to auto)
        IoProvider provider2 = IoProviderFactory.createProvider("unknown");
        assertNotNull(provider2);
        assertTrue(provider2.isAvailable());

        // Test case insensitivity
        IoProvider provider3 = IoProviderFactory.createProvider("NIO");
        assertEquals("NIO", provider3.name());

        IoProvider provider4 = IoProviderFactory.createProvider("AUTO");
        assertNotNull(provider4);
    }

    @Test
    public void testProviderClose() {
        IoProvider provider = IoProviderFactory.createProvider("nio");
        assertDoesNotThrow(() -> provider.close());
    }
}
