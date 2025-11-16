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
package org.apache.kafka.connect.cdc.postgres;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.cdc.CapturePosition;

import java.util.HashMap;
import java.util.Map;

/**
 * Represents a position in the PostgreSQL WAL (Write-Ahead Log).
 */
public class PostgreSQLPosition implements CapturePosition {
    private final String lsn; // Log Sequence Number
    private final long transactionId;

    public PostgreSQLPosition(String lsn, long transactionId) {
        this.lsn = lsn;
        this.transactionId = transactionId;
    }

    public String getLsn() {
        return lsn;
    }

    public long getTransactionId() {
        return transactionId;
    }

    @Override
    public String serialize() {
        try {
            ObjectMapper mapper = new ObjectMapper();
            Map<String, Object> data = new HashMap<>();
            data.put("lsn", lsn);
            data.put("xid", transactionId);
            return mapper.writeValueAsString(data);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize PostgreSQL position", e);
        }
    }

    public static PostgreSQLPosition deserialize(String json) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            @SuppressWarnings("unchecked")
            Map<String, Object> data = mapper.readValue(json, Map.class);
            return new PostgreSQLPosition(
                (String) data.get("lsn"),
                ((Number) data.get("xid")).longValue()
            );
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize PostgreSQL position", e);
        }
    }
}
