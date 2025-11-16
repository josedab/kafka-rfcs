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

/**
 * Represents a Kafka request event captured by eBPF.
 */
public class KafkaRequestEvent {
    private final long timestamp;
    private final long requestId;
    private final int apiKey;
    private final int apiVersion;
    private final int cpu;
    private final int pid;
    private final String processName;

    public KafkaRequestEvent(
        long timestamp,
        long requestId,
        int apiKey,
        int apiVersion,
        int cpu,
        int pid,
        String processName
    ) {
        this.timestamp = timestamp;
        this.requestId = requestId;
        this.apiKey = apiKey;
        this.apiVersion = apiVersion;
        this.cpu = cpu;
        this.pid = pid;
        this.processName = processName;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public long getRequestId() {
        return requestId;
    }

    public int getApiKey() {
        return apiKey;
    }

    public int getApiVersion() {
        return apiVersion;
    }

    public int getCpu() {
        return cpu;
    }

    public int getPid() {
        return pid;
    }

    public String getProcessName() {
        return processName;
    }

    public long getDuration() {
        // This would be calculated from stage events
        return 0;
    }

    @Override
    public String toString() {
        return "KafkaRequestEvent{" +
               "timestamp=" + timestamp +
               ", requestId=" + requestId +
               ", apiKey=" + apiKey +
               ", apiVersion=" + apiVersion +
               ", cpu=" + cpu +
               ", pid=" + pid +
               ", processName='" + processName + '\'' +
               '}';
    }
}
