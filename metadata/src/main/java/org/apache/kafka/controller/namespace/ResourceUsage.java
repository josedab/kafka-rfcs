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
package org.apache.kafka.controller.namespace;

/**
 * Represents current resource usage for a namespace.
 */
public class ResourceUsage {
    private final String allocationId;
    private final long cpuMillis;
    private final long memoryBytes;
    private final long storageBytes;
    private final long networkBytes;

    public ResourceUsage(
            String allocationId,
            long cpuMillis,
            long memoryBytes,
            long storageBytes,
            long networkBytes) {
        this.allocationId = allocationId;
        this.cpuMillis = cpuMillis;
        this.memoryBytes = memoryBytes;
        this.storageBytes = storageBytes;
        this.networkBytes = networkBytes;
    }

    public String getAllocationId() {
        return allocationId;
    }

    public long getCpuMillis() {
        return cpuMillis;
    }

    public long getMemoryBytes() {
        return memoryBytes;
    }

    public long getStorageBytes() {
        return storageBytes;
    }

    public long getNetworkBytes() {
        return networkBytes;
    }
}
