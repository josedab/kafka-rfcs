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
package org.apache.kafka.ebpf.events;

import java.util.Arrays;

/**
 * Represents a performance profiling event with stack trace.
 */
public class PerformanceEvent {
    private final long timestamp;
    private final int pid;
    private final int cpu;
    private final long[] kernelStack;
    private final long[] userStack;

    public PerformanceEvent(
        long timestamp,
        int pid,
        int cpu,
        long[] kernelStack,
        long[] userStack
    ) {
        this.timestamp = timestamp;
        this.pid = pid;
        this.cpu = cpu;
        this.kernelStack = kernelStack;
        this.userStack = userStack;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public int getPid() {
        return pid;
    }

    public int getCpu() {
        return cpu;
    }

    public long[] getKernelStack() {
        return kernelStack;
    }

    public long[] getUserStack() {
        return userStack;
    }

    @Override
    public String toString() {
        return "PerformanceEvent{" +
               "timestamp=" + timestamp +
               ", pid=" + pid +
               ", cpu=" + cpu +
               ", kernelStackDepth=" + (kernelStack != null ? kernelStack.length : 0) +
               ", userStackDepth=" + (userStack != null ? userStack.length : 0) +
               '}';
    }
}
