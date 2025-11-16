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

/**
 * Represents a QUIC session ticket for 0-RTT connection resumption.
 * Session tickets contain encrypted connection state that allows clients
 * to resume previous sessions without performing a full handshake.
 */
public class SessionTicket {
    private final String brokerId;
    private final long creationTime;
    private final long expirationTime;
    private final byte[] ticketData;

    public SessionTicket(String brokerId, long creationTime, long validityMs) {
        this.brokerId = brokerId;
        this.creationTime = creationTime;
        this.expirationTime = creationTime + validityMs;
        // In a real implementation, this would be encrypted ticket data from the QUIC library
        this.ticketData = new byte[0];
    }

    /**
     * Check if the session ticket has expired
     */
    public boolean isExpired() {
        return System.currentTimeMillis() > expirationTime;
    }

    /**
     * Get the broker ID associated with this ticket
     */
    public String getBrokerId() {
        return brokerId;
    }

    /**
     * Get the ticket creation time
     */
    public long getCreationTime() {
        return creationTime;
    }

    /**
     * Get the ticket expiration time
     */
    public long getExpirationTime() {
        return expirationTime;
    }

    /**
     * Get the encrypted ticket data
     */
    public byte[] getTicketData() {
        return ticketData;
    }

    /**
     * Get the remaining validity time in milliseconds
     */
    public long getRemainingValidityMs() {
        return Math.max(0, expirationTime - System.currentTimeMillis());
    }

    @Override
    public String toString() {
        return "SessionTicket{" +
            "brokerId='" + brokerId + '\'' +
            ", creationTime=" + creationTime +
            ", expirationTime=" + expirationTime +
            ", expired=" + isExpired() +
            '}';
    }
}
