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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.foreign.*;
import java.lang.invoke.MethodHandle;

/**
 * Native bindings for io_uring syscalls using Project Panama's Foreign Function API.
 *
 * This class provides low-level access to Linux's io_uring interface for
 * high-performance async I/O operations.
 *
 * Requires JDK 21+ with Project Panama support.
 */
public class IoUringNative {
    private static final Logger log = LoggerFactory.getLogger(IoUringNative.class);

    // io_uring operation codes
    public static final byte IORING_OP_NOP = 0;
    public static final byte IORING_OP_READV = 1;
    public static final byte IORING_OP_WRITEV = 2;
    public static final byte IORING_OP_FSYNC = 3;
    public static final byte IORING_OP_READ_FIXED = 4;
    public static final byte IORING_OP_WRITE_FIXED = 5;
    public static final byte IORING_OP_POLL_ADD = 6;
    public static final byte IORING_OP_POLL_REMOVE = 7;
    public static final byte IORING_OP_SYNC_FILE_RANGE = 8;
    public static final byte IORING_OP_SENDMSG = 9;
    public static final byte IORING_OP_RECVMSG = 10;
    public static final byte IORING_OP_TIMEOUT = 11;
    public static final byte IORING_OP_ACCEPT = 13;
    public static final byte IORING_OP_READ = 22;
    public static final byte IORING_OP_WRITE = 23;
    public static final byte IORING_OP_SEND = 26;
    public static final byte IORING_OP_RECV = 27;

    // io_uring setup flags
    public static final int IORING_SETUP_IOPOLL = 1 << 0;
    public static final int IORING_SETUP_SQPOLL = 1 << 1;
    public static final int IORING_SETUP_SQ_AFF = 1 << 2;
    public static final int IORING_SETUP_CQSIZE = 1 << 3;

    // io_uring enter flags
    public static final int IORING_ENTER_GETEVENTS = 1 << 0;
    public static final int IORING_ENTER_SQ_WAKEUP = 1 << 1;

    // Poll event masks (same as epoll)
    public static final int POLLIN = 0x0001;
    public static final int POLLOUT = 0x0004;
    public static final int POLLERR = 0x0008;
    public static final int POLLHUP = 0x0010;

    // Method handles for syscalls
    private static final MethodHandle io_uring_setup;
    private static final MethodHandle io_uring_enter;
    private static final MethodHandle io_uring_register;
    private static final MethodHandle mmap;
    private static final MethodHandle munmap;

    // Availability flag
    private static final boolean available;
    private static String unavailabilityReason;

    static {
        boolean tempAvailable = false;
        try {
            // Check if we're running on Linux
            String osName = System.getProperty("os.name", "").toLowerCase();
            if (!osName.contains("linux")) {
                unavailabilityReason = "io_uring is only available on Linux";
            } else {
                // Try to load the native linker
                Linker linker = Linker.nativeLinker();
                SymbolLookup stdlib = linker.defaultLookup();

                // Initialize method handles for io_uring syscalls
                io_uring_setup = createSetupHandle(linker, stdlib);
                io_uring_enter = createEnterHandle(linker, stdlib);
                io_uring_register = createRegisterHandle(linker, stdlib);
                mmap = createMmapHandle(linker, stdlib);
                munmap = createMunmapHandle(linker, stdlib);

                // Verify availability by attempting a probe
                if (probeIoUring()) {
                    tempAvailable = true;
                    log.info("io_uring native bindings initialized successfully");
                } else {
                    unavailabilityReason = "io_uring probe failed - kernel may not support io_uring (requires Linux 5.1+)";
                }
            }
        } catch (UnsatisfiedLinkError e) {
            unavailabilityReason = "Failed to link io_uring syscalls: " + e.getMessage();
            log.debug("io_uring not available", e);
        } catch (Exception e) {
            unavailabilityReason = "Failed to initialize io_uring: " + e.getMessage();
            log.debug("io_uring not available", e);
        }

        available = tempAvailable;
    }

    /**
     * Checks if io_uring is available on this system.
     *
     * @return true if io_uring is available
     */
    public static boolean isAvailable() {
        return available;
    }

    /**
     * Returns the reason why io_uring is not available, or null if it is available.
     *
     * @return error message or null
     */
    public static String getUnavailabilityReason() {
        return unavailabilityReason;
    }

    /**
     * Sets up an io_uring context.
     *
     * @param entries number of entries in the submission queue
     * @param params parameters for io_uring setup
     * @return file descriptor for the io_uring instance, or negative on error
     */
    public static int setup(int entries, MemorySegment params) {
        ensureAvailable();
        try {
            return (int) io_uring_setup.invokeExact(entries, params);
        } catch (Throwable t) {
            throw new RuntimeException("io_uring_setup failed", t);
        }
    }

    /**
     * Submits I/O requests and/or waits for completions.
     *
     * @param fd io_uring file descriptor
     * @param toSubmit number of entries to submit
     * @param minComplete minimum number of completions to wait for
     * @param flags flags for the operation
     * @return number of I/Os submitted, or negative on error
     */
    public static int enter(int fd, int toSubmit, int minComplete, int flags) {
        ensureAvailable();
        try {
            return (int) io_uring_enter.invokeExact(fd, toSubmit, minComplete, flags, MemorySegment.NULL);
        } catch (Throwable t) {
            throw new RuntimeException("io_uring_enter failed", t);
        }
    }

    /**
     * Registers resources with io_uring.
     *
     * @param fd io_uring file descriptor
     * @param opcode registration operation code
     * @param arg operation argument
     * @param nrArgs number of arguments
     * @return 0 on success, or negative on error
     */
    public static int register(int fd, int opcode, MemorySegment arg, int nrArgs) {
        ensureAvailable();
        try {
            return (int) io_uring_register.invokeExact(fd, opcode, arg, nrArgs);
        } catch (Throwable t) {
            throw new RuntimeException("io_uring_register failed", t);
        }
    }

    /**
     * Maps memory for io_uring rings.
     *
     * @param addr preferred address (usually NULL)
     * @param length size to map
     * @param prot protection flags
     * @param flags mapping flags
     * @param fd file descriptor
     * @param offset offset in the file
     * @return memory segment for the mapped region
     */
    public static MemorySegment mmap(MemorySegment addr, long length, int prot, int flags, int fd, long offset) {
        ensureAvailable();
        try {
            return (MemorySegment) mmap.invokeExact(addr, length, prot, flags, fd, offset);
        } catch (Throwable t) {
            throw new RuntimeException("mmap failed", t);
        }
    }

    /**
     * Unmaps memory.
     *
     * @param addr address to unmap
     * @param length size to unmap
     * @return 0 on success, or negative on error
     */
    public static int munmap(MemorySegment addr, long length) {
        ensureAvailable();
        try {
            return (int) munmap.invokeExact(addr, length);
        } catch (Throwable t) {
            throw new RuntimeException("munmap failed", t);
        }
    }

    private static MethodHandle createSetupHandle(Linker linker, SymbolLookup lookup) {
        return linker.downcallHandle(
                lookup.find("io_uring_setup").orElseThrow(),
                FunctionDescriptor.of(
                        ValueLayout.JAVA_INT,      // return: int (fd)
                        ValueLayout.JAVA_INT,      // entries
                        ValueLayout.ADDRESS        // params
                )
        );
    }

    private static MethodHandle createEnterHandle(Linker linker, SymbolLookup lookup) {
        return linker.downcallHandle(
                lookup.find("io_uring_enter").orElseThrow(),
                FunctionDescriptor.of(
                        ValueLayout.JAVA_INT,      // return: int
                        ValueLayout.JAVA_INT,      // fd
                        ValueLayout.JAVA_INT,      // to_submit
                        ValueLayout.JAVA_INT,      // min_complete
                        ValueLayout.JAVA_INT,      // flags
                        ValueLayout.ADDRESS        // sig (sigset_t *)
                )
        );
    }

    private static MethodHandle createRegisterHandle(Linker linker, SymbolLookup lookup) {
        return linker.downcallHandle(
                lookup.find("io_uring_register").orElseThrow(),
                FunctionDescriptor.of(
                        ValueLayout.JAVA_INT,      // return: int
                        ValueLayout.JAVA_INT,      // fd
                        ValueLayout.JAVA_INT,      // opcode
                        ValueLayout.ADDRESS,       // arg
                        ValueLayout.JAVA_INT       // nr_args
                )
        );
    }

    private static MethodHandle createMmapHandle(Linker linker, SymbolLookup lookup) {
        return linker.downcallHandle(
                lookup.find("mmap").orElseThrow(),
                FunctionDescriptor.of(
                        ValueLayout.ADDRESS,       // return: void*
                        ValueLayout.ADDRESS,       // addr
                        ValueLayout.JAVA_LONG,     // length
                        ValueLayout.JAVA_INT,      // prot
                        ValueLayout.JAVA_INT,      // flags
                        ValueLayout.JAVA_INT,      // fd
                        ValueLayout.JAVA_LONG      // offset
                )
        );
    }

    private static MethodHandle createMunmapHandle(Linker linker, SymbolLookup lookup) {
        return linker.downcallHandle(
                lookup.find("munmap").orElseThrow(),
                FunctionDescriptor.of(
                        ValueLayout.JAVA_INT,      // return: int
                        ValueLayout.ADDRESS,       // addr
                        ValueLayout.JAVA_LONG      // length
                )
        );
    }

    /**
     * Probes if io_uring is supported by attempting to create a minimal instance.
     *
     * @return true if io_uring is supported
     */
    private static boolean probeIoUring() {
        try {
            Arena arena = Arena.ofConfined();
            try {
                // Allocate params structure (120 bytes for io_uring_params)
                MemorySegment params = arena.allocate(120);

                // Try to create an io_uring with minimal entries
                int fd = (int) io_uring_setup.invokeExact(2, params);

                if (fd >= 0) {
                    // Success - close it (using libc close)
                    SymbolLookup stdlib = Linker.nativeLinker().defaultLookup();
                    MethodHandle close = Linker.nativeLinker().downcallHandle(
                            stdlib.find("close").orElseThrow(),
                            FunctionDescriptor.of(ValueLayout.JAVA_INT, ValueLayout.JAVA_INT)
                    );
                    close.invokeExact(fd);
                    return true;
                }
            } finally {
                arena.close();
            }
        } catch (Throwable t) {
            log.debug("io_uring probe failed", t);
        }
        return false;
    }

    private static void ensureAvailable() {
        if (!available) {
            throw new UnsupportedOperationException("io_uring is not available: " + unavailabilityReason);
        }
    }

    // Prevent instantiation
    private IoUringNative() {
    }
}
