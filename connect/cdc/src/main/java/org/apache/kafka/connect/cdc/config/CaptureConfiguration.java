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
package org.apache.kafka.connect.cdc.config;

import java.util.List;
import java.util.Map;

/**
 * Configuration for CDC capture.
 */
public class CaptureConfiguration {
    private final String hostname;
    private final int port;
    private final String username;
    private final String password;
    private final String database;
    private final List<String> includedTables;
    private final List<String> excludedTables;
    private final Map<String, Object> additionalConfig;

    public CaptureConfiguration(
            String hostname,
            int port,
            String username,
            String password,
            String database,
            List<String> includedTables,
            List<String> excludedTables,
            Map<String, Object> additionalConfig) {
        this.hostname = hostname;
        this.port = port;
        this.username = username;
        this.password = password;
        this.database = database;
        this.includedTables = includedTables;
        this.excludedTables = excludedTables;
        this.additionalConfig = additionalConfig;
    }

    public String getHostname() {
        return hostname;
    }

    public int getPort() {
        return port;
    }

    public String getUsername() {
        return username;
    }

    public String getPassword() {
        return password;
    }

    public String getDatabase() {
        return database;
    }

    public List<String> getIncludedTables() {
        return includedTables;
    }

    public List<String> getExcludedTables() {
        return excludedTables;
    }

    public String getBinlogFile() {
        return (String) additionalConfig.getOrDefault("binlog.file", "");
    }

    public long getBinlogPosition() {
        return (long) additionalConfig.getOrDefault("binlog.position", 0L);
    }

    public int getSnapshotParallelism() {
        return (int) additionalConfig.getOrDefault("snapshot.parallelism", 4);
    }
}
