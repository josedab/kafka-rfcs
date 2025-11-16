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
package org.apache.kafka.connect.cdc.mysql;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.connect.cdc.CapturePosition;

import java.util.HashMap;
import java.util.Map;

/**
 * Represents a position in the MySQL binary log.
 */
public class MySQLPosition implements CapturePosition {
    private final String binlogFile;
    private final long binlogPosition;
    private final String gtidSet;

    public MySQLPosition(String binlogFile, long binlogPosition, String gtidSet) {
        this.binlogFile = binlogFile;
        this.binlogPosition = binlogPosition;
        this.gtidSet = gtidSet;
    }

    public String getBinlogFile() {
        return binlogFile;
    }

    public long getBinlogPosition() {
        return binlogPosition;
    }

    public String getGtidSet() {
        return gtidSet;
    }

    @Override
    public String serialize() {
        try {
            ObjectMapper mapper = new ObjectMapper();
            Map<String, Object> data = new HashMap<>();
            data.put("file", binlogFile);
            data.put("position", binlogPosition);
            data.put("gtid_set", gtidSet);
            return mapper.writeValueAsString(data);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize MySQL position", e);
        }
    }

    public static MySQLPosition deserialize(String json) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            @SuppressWarnings("unchecked")
            Map<String, Object> data = mapper.readValue(json, Map.class);
            return new MySQLPosition(
                (String) data.get("file"),
                ((Number) data.get("position")).longValue(),
                (String) data.get("gtid_set")
            );
        } catch (Exception e) {
            throw new RuntimeException("Failed to deserialize MySQL position", e);
        }
    }
}
