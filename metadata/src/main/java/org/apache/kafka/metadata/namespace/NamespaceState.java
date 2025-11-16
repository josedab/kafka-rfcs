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
package org.apache.kafka.metadata.namespace;

import java.util.Objects;

/**
 * Represents the current state of a namespace including its status,
 * resource allocation IDs, and isolation context.
 */
public class NamespaceState {
    private final Namespace.Status status;
    private final String allocationId;
    private final String isolationId;
    private final String securityId;
    private final long createdTime;
    private final long lastModifiedTime;

    public NamespaceState(
            Namespace.Status status,
            String allocationId,
            String isolationId,
            String securityId,
            long createdTime,
            long lastModifiedTime) {
        this.status = Objects.requireNonNull(status, "status cannot be null");
        this.allocationId = allocationId;
        this.isolationId = isolationId;
        this.securityId = securityId;
        this.createdTime = createdTime;
        this.lastModifiedTime = lastModifiedTime;
    }

    public Namespace.Status getStatus() {
        return status;
    }

    public String getAllocationId() {
        return allocationId;
    }

    public String getIsolationId() {
        return isolationId;
    }

    public String getSecurityId() {
        return securityId;
    }

    public long getCreatedTime() {
        return createdTime;
    }

    public long getLastModifiedTime() {
        return lastModifiedTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        NamespaceState that = (NamespaceState) o;
        return createdTime == that.createdTime &&
               lastModifiedTime == that.lastModifiedTime &&
               status == that.status &&
               Objects.equals(allocationId, that.allocationId) &&
               Objects.equals(isolationId, that.isolationId) &&
               Objects.equals(securityId, that.securityId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(status, allocationId, isolationId, securityId, createdTime, lastModifiedTime);
    }

    @Override
    public String toString() {
        return "NamespaceState{" +
               "status=" + status +
               ", allocationId='" + allocationId + '\'' +
               ", isolationId='" + isolationId + '\'' +
               ", securityId='" + securityId + '\'' +
               ", createdTime=" + createdTime +
               ", lastModifiedTime=" + lastModifiedTime +
               '}';
    }
}
