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
 * Represents a network event captured by eBPF.
 */
public class NetworkEvent {
    public enum Direction {
        INBOUND,
        OUTBOUND
    }

    private final long timestamp;
    private final long bytes;
    private final String sourceAddress;
    private final String destAddress;
    private final int sourcePort;
    private final int destPort;
    private final Direction direction;

    public NetworkEvent(
        long timestamp,
        long bytes,
        String sourceAddress,
        String destAddress,
        int sourcePort,
        int destPort,
        Direction direction
    ) {
        this.timestamp = timestamp;
        this.bytes = bytes;
        this.sourceAddress = sourceAddress;
        this.destAddress = destAddress;
        this.sourcePort = sourcePort;
        this.destPort = destPort;
        this.direction = direction;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public long getBytes() {
        return bytes;
    }

    public String getSourceAddress() {
        return sourceAddress;
    }

    public String getDestAddress() {
        return destAddress;
    }

    public int getSourcePort() {
        return sourcePort;
    }

    public int getDestPort() {
        return destPort;
    }

    public Direction getDirection() {
        return direction;
    }

    @Override
    public String toString() {
        return "NetworkEvent{" +
               "timestamp=" + timestamp +
               ", bytes=" + bytes +
               ", sourceAddress='" + sourceAddress + '\'' +
               ", destAddress='" + destAddress + '\'' +
               ", sourcePort=" + sourcePort +
               ", destPort=" + destPort +
               ", direction=" + direction +
               '}';
    }
}
