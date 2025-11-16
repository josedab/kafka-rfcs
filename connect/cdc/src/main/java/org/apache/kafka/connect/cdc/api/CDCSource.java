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
package org.apache.kafka.connect.cdc.api;

import org.apache.kafka.connect.cdc.config.CaptureConfiguration;

import java.util.UUID;

/**
 * Represents a CDC source (database).
 */
public class CDCSource {
    private final String id;
    private final String name;
    private final CDCManager.DatabaseType databaseType;
    private final CaptureConfiguration config;

    public CDCSource(String name, CDCManager.DatabaseType databaseType, CaptureConfiguration config) {
        this.id = UUID.randomUUID().toString();
        this.name = name;
        this.databaseType = databaseType;
        this.config = config;
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public CDCManager.DatabaseType getDatabaseType() {
        return databaseType;
    }

    public CaptureConfiguration getConfig() {
        return config;
    }
}
