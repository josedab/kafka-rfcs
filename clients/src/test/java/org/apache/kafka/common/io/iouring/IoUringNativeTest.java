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
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for IoUringNative.
 *
 * These tests verify the availability detection and basic functionality
 * of io_uring native bindings.
 */
public class IoUringNativeTest {

    @Test
    public void testAvailabilityDetection() {
        // On Linux, io_uring may or may not be available depending on kernel version
        // On other platforms, it should never be available
        boolean available = IoUringNative.isAvailable();

        if (!available) {
            // If not available, there should be a reason
            assertNotNull(IoUringNative.getUnavailabilityReason());
            assertFalse(IoUringNative.getUnavailabilityReason().isEmpty());
        } else {
            // If available, no reason should be given
            assertNull(IoUringNative.getUnavailabilityReason());
        }
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    public void testLinuxPlatform() {
        // On Linux, we should at least attempt to detect io_uring
        // It may or may not be available depending on kernel version
        boolean available = IoUringNative.isAvailable();

        if (!available) {
            String reason = IoUringNative.getUnavailabilityReason();
            // Should mention either kernel version or missing support
            assertTrue(
                    reason.contains("kernel") || reason.contains("5.1") ||
                    reason.contains("syscall") || reason.contains("probe"),
                    "Unavailability reason should be informative: " + reason
            );
        }
    }

    @Test
    @EnabledOnOs({OS.WINDOWS, OS.MAC})
    public void testNonLinuxPlatform() {
        // On non-Linux platforms, io_uring should never be available
        assertFalse(IoUringNative.isAvailable());
        assertNotNull(IoUringNative.getUnavailabilityReason());
        assertTrue(IoUringNative.getUnavailabilityReason().contains("Linux"));
    }

    @Test
    public void testOperationConstants() {
        // Verify that operation constants are defined
        assertEquals(0, IoUringNative.IORING_OP_NOP);
        assertEquals(22, IoUringNative.IORING_OP_READ);
        assertEquals(23, IoUringNative.IORING_OP_WRITE);
        assertTrue(IoUringNative.IORING_OP_SEND > 0);
        assertTrue(IoUringNative.IORING_OP_RECV > 0);
    }

    @Test
    public void testPollConstants() {
        // Verify poll event masks
        assertEquals(0x0001, IoUringNative.POLLIN);
        assertEquals(0x0004, IoUringNative.POLLOUT);
        assertTrue(IoUringNative.POLLERR > 0);
        assertTrue(IoUringNative.POLLHUP > 0);
    }

    @Test
    public void testSetupFlags() {
        // Verify setup flags
        assertTrue(IoUringNative.IORING_SETUP_IOPOLL > 0);
        assertTrue(IoUringNative.IORING_SETUP_SQPOLL > 0);
        assertTrue(IoUringNative.IORING_SETUP_SQ_AFF > 0);
        assertTrue(IoUringNative.IORING_SETUP_CQSIZE > 0);
    }
}
