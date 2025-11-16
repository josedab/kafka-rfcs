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
package org.apache.kafka.common.io.iouring;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for IoUringContext.
 */
public class IoUringContextTest {

    @Test
    @EnabledIf("org.apache.kafka.common.io.iouring.IoUringNative#isAvailable")
    public void testCreateContext() throws IOException {
        try (IoUringContext context = new IoUringContext(256)) {
            assertNotNull(context);
            assertEquals(256, context.getQueueDepth());
            assertTrue(context.getRingFd() >= 0);
            assertNotNull(context.getSubmissionQueue());
            assertNotNull(context.getCompletionQueue());
        }
    }

    @Test
    @EnabledIf("org.apache.kafka.common.io.iouring.IoUringNative#isAvailable")
    public void testBuilder() throws IOException {
        try (IoUringContext context = new IoUringContext.Builder()
                .queueDepth(128)
                .build()) {
            assertNotNull(context);
            assertEquals(128, context.getQueueDepth());
        }
    }

    @Test
    public void testBuilderValidation() {
        IoUringContext.Builder builder = new IoUringContext.Builder();

        // Test invalid queue depths
        assertThrows(IllegalArgumentException.class, () -> builder.queueDepth(0));
        assertThrows(IllegalArgumentException.class, () -> builder.queueDepth(-1));
        assertThrows(IllegalArgumentException.class, () -> builder.queueDepth(5000));
    }

    @Test
    @EnabledIf("org.apache.kafka.common.io.iouring.IoUringNative#isAvailable")
    public void testSubmit() throws IOException {
        try (IoUringContext context = new IoUringContext(256)) {
            // Should not throw even with no pending operations
            int submitted = context.submit();
            assertEquals(0, submitted);
        }
    }

    @Test
    @EnabledIf("org.apache.kafka.common.io.iouring.IoUringNative#isAvailable")
    public void testCloseIdempotent() throws IOException {
        IoUringContext context = new IoUringContext(256);
        context.close();

        // Second close should not throw
        assertDoesNotThrow(() -> context.close());
    }

    @Test
    public void testUnavailableContext() {
        if (!IoUringNative.isAvailable()) {
            assertThrows(IOException.class, () -> new IoUringContext(256));
        }
    }
}
