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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Represents a schema definition for Kafka topics.
 */
public class Schema {
    private final String name;
    private final String namespace;
    private final String topic;
    private final String partitionKey;
    private final List<Field> fields;
    private final int version;
    private final CompatibilityMode compatibilityMode;
    private final List<Migration> migrations;

    private Schema(Builder builder) {
        this.name = Objects.requireNonNull(builder.name, "Schema name cannot be null");
        this.namespace = builder.namespace;
        this.topic = builder.topic;
        this.partitionKey = builder.partitionKey;
        this.fields = new ArrayList<>(builder.fields);
        this.version = builder.version;
        this.compatibilityMode = builder.compatibilityMode != null
            ? builder.compatibilityMode
            : CompatibilityMode.BACKWARD;
        this.migrations = new ArrayList<>(builder.migrations);
    }

    public String getName() {
        return name;
    }

    public String getNamespace() {
        return namespace;
    }

    public String getTopic() {
        return topic;
    }

    public String getPartitionKey() {
        return partitionKey;
    }

    public List<Field> getFields() {
        return new ArrayList<>(fields);
    }

    public int getVersion() {
        return version;
    }

    public CompatibilityMode getCompatibilityMode() {
        return compatibilityMode;
    }

    public List<Migration> getMigrations() {
        return new ArrayList<>(migrations);
    }

    public Optional<Field> getField(String fieldName) {
        return fields.stream()
                .filter(f -> f.getName().equals(fieldName))
                .findFirst();
    }

    public boolean hasField(String fieldName) {
        return getField(fieldName).isPresent();
    }

    public void addMigration(Migration migration) {
        this.migrations.add(migration);
    }

    /**
     * Converts the schema to JSON representation.
     */
    public String toJson() {
        try {
            ObjectMapper mapper = new ObjectMapper();
            ObjectNode root = mapper.createObjectNode();
            root.put("name", name);
            root.put("namespace", namespace);
            root.put("topic", topic);
            root.put("partitionKey", partitionKey);
            root.put("version", version);
            root.put("compatibilityMode", compatibilityMode.name());

            // Add fields array
            // Simplified for now - full implementation would serialize all field details
            root.putArray("fields");

            return mapper.writeValueAsString(root);
        } catch (Exception e) {
            throw new RuntimeException("Failed to convert schema to JSON", e);
        }
    }

    /**
     * Creates a Schema from JSON representation.
     */
    public static Schema fromJson(String json) {
        try {
            ObjectMapper mapper = new ObjectMapper();
            ObjectNode root = mapper.readValue(json, ObjectNode.class);

            Builder builder = builder(root.get("name").asText())
                    .namespace(root.get("namespace").asText())
                    .topic(root.get("topic").asText())
                    .partitionKey(root.get("partitionKey").asText())
                    .version(root.get("version").asInt())
                    .compatibilityMode(CompatibilityMode.valueOf(
                        root.get("compatibilityMode").asText()));

            // Parse fields - simplified for now
            return builder.build();
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse schema from JSON", e);
        }
    }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public static class Builder {
        private final String name;
        private String namespace = "";
        private String topic = "";
        private String partitionKey = "";
        private final List<Field> fields = new ArrayList<>();
        private int version = 1;
        private CompatibilityMode compatibilityMode = CompatibilityMode.BACKWARD;
        private final List<Migration> migrations = new ArrayList<>();

        public Builder(String name) {
            this.name = name;
        }

        public Builder namespace(String namespace) {
            this.namespace = namespace;
            return this;
        }

        public Builder topic(String topic) {
            this.topic = topic;
            return this;
        }

        public Builder partitionKey(String partitionKey) {
            this.partitionKey = partitionKey;
            return this;
        }

        public Builder addField(Field field) {
            this.fields.add(field);
            return this;
        }

        public Builder fields(List<Field> fields) {
            this.fields.clear();
            this.fields.addAll(fields);
            return this;
        }

        public Builder version(int version) {
            this.version = version;
            return this;
        }

        public Builder compatibilityMode(CompatibilityMode mode) {
            this.compatibilityMode = mode;
            return this;
        }

        public Builder addMigration(Migration migration) {
            this.migrations.add(migration);
            return this;
        }

        public Schema build() {
            return new Schema(this);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Schema schema = (Schema) o;
        return version == schema.version &&
                Objects.equals(name, schema.name) &&
                Objects.equals(namespace, schema.namespace) &&
                Objects.equals(topic, schema.topic);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, namespace, topic, version);
    }

    @Override
    public String toString() {
        return "Schema{" +
                "name='" + name + '\'' +
                ", namespace='" + namespace + '\'' +
                ", topic='" + topic + '\'' +
                ", version=" + version +
                ", fields=" + fields.size() +
                '}';
    }
}
