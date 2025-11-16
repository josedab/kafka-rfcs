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
package org.apache.kafka.connect.cdc.schema;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Registry for table schemas with versioning support.
 */
public class SchemaRegistry {
    private final Map<String, Map<Integer, TableSchema>> schemas = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> versions = new ConcurrentHashMap<>();

    /**
     * Register a new schema version for a table.
     */
    public int register(String tableId, TableSchema schema) {
        versions.putIfAbsent(tableId, new AtomicInteger(0));
        int version = versions.get(tableId).incrementAndGet();

        schemas.putIfAbsent(tableId, new ConcurrentHashMap<>());
        schemas.get(tableId).put(version, schema);

        return version;
    }

    /**
     * Get a specific version of a schema.
     */
    public TableSchema getSchema(String tableId, int version) {
        Map<Integer, TableSchema> tableSchemas = schemas.get(tableId);
        return tableSchemas != null ? tableSchemas.get(version) : null;
    }

    /**
     * Get the latest version of a schema.
     */
    public TableSchema getLatestSchema(String tableId) {
        AtomicInteger version = versions.get(tableId);
        if (version == null) {
            return null;
        }
        return getSchema(tableId, version.get());
    }

    /**
     * Get the current version number for a table.
     */
    public int getCurrentVersion(String tableId) {
        AtomicInteger version = versions.get(tableId);
        return version != null ? version.get() : 0;
    }
}
