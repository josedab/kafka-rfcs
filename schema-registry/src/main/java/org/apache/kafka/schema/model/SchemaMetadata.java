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
package org.apache.kafka.schema.model;

import java.util.Objects;

/**
 * Metadata about a registered schema.
 */
public class SchemaMetadata {
    private final String id;
    private final String name;
    private final int version;
    private final String schemaJson;
    private final long timestamp;

    public SchemaMetadata(String name, int version, String schemaJson, long timestamp) {
        this.id = generateId(name, version);
        this.name = Objects.requireNonNull(name, "Schema name cannot be null");
        this.version = version;
        this.schemaJson = Objects.requireNonNull(schemaJson, "Schema JSON cannot be null");
        this.timestamp = timestamp;
    }

    private static String generateId(String name, int version) {
        return name + "-v" + version;
    }

    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public int getVersion() {
        return version;
    }

    public String getSchemaJson() {
        return schemaJson;
    }

    public long getTimestamp() {
        return timestamp;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SchemaMetadata that = (SchemaMetadata) o;
        return version == that.version &&
                Objects.equals(name, that.name);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, version);
    }

    @Override
    public String toString() {
        return "SchemaMetadata{" +
                "id='" + id + '\'' +
                ", name='" + name + '\'' +
                ", version=" + version +
                ", timestamp=" + timestamp +
                '}';
    }
}
