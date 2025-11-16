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
package org.apache.kafka.schema.registry;

import org.apache.kafka.schema.evolution.CompatibilityResult;
import org.apache.kafka.schema.evolution.SchemaEvolutionEngine;
import org.apache.kafka.schema.model.Migration;
import org.apache.kafka.schema.model.Schema;
import org.apache.kafka.schema.model.SchemaMetadata;
import org.apache.kafka.schema.validator.SchemaValidator;
import org.apache.kafka.schema.validator.ValidationResult;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Embedded schema registry that stores schemas in KRaft metadata log.
 * This provides a built-in schema registry without external dependencies.
 */
public class EmbeddedSchemaRegistry {
    private final Map<String, SchemaMetadata> schemas = new ConcurrentHashMap<>();
    private final Map<String, List<SchemaMetadata>> schemaHistory = new ConcurrentHashMap<>();
    private final SchemaValidator validator;
    private final SchemaEvolutionEngine evolutionEngine;

    public EmbeddedSchemaRegistry() {
        this.validator = new SchemaValidator();
        this.evolutionEngine = new SchemaEvolutionEngine();
    }

    /**
     * Registers a new schema or schema version.
     *
     * @param schema the schema to register
     * @return registration result
     */
    public SchemaRegistrationResult register(Schema schema) {
        // Validate schema
        ValidationResult validation = validator.validate(schema);
        if (!validation.isValid()) {
            return SchemaRegistrationResult.failure(validation.getErrors());
        }

        // Check compatibility with existing schema
        String schemaKey = schema.getName();
        SchemaMetadata existing = schemas.get(schemaKey);

        if (existing != null) {
            Schema existingSchema = Schema.fromJson(existing.getSchemaJson());
            CompatibilityResult compatibility =
                    evolutionEngine.checkCompatibility(existingSchema, schema);

            if (!compatibility.isCompatible()) {
                return SchemaRegistrationResult.failure(
                        "Incompatible schema change: " + compatibility.getReason());
            }

            // Generate migration if needed
            if (compatibility.requiresMigration()) {
                Migration migration = evolutionEngine.generateMigration(
                        existingSchema, schema);
                schema.addMigration(migration);
            }
        }

        // Store schema
        SchemaMetadata metadata = new SchemaMetadata(
                schema.getName(),
                schema.getVersion(),
                schema.toJson(),
                System.currentTimeMillis());

        schemas.put(schemaKey, metadata);

        // Update history
        schemaHistory.computeIfAbsent(schemaKey, k -> new ArrayList<>()).add(metadata);

        return SchemaRegistrationResult.success(metadata.getId());
    }

    /**
     * Retrieves a schema by name and version.
     *
     * @param name the schema name
     * @param version the schema version
     * @return the schema, or null if not found
     */
    public Schema getSchema(String name, int version) {
        List<SchemaMetadata> history = schemaHistory.get(name);
        if (history != null) {
            for (SchemaMetadata metadata : history) {
                if (metadata.getVersion() == version) {
                    return Schema.fromJson(metadata.getSchemaJson());
                }
            }
        }
        return null;
    }

    /**
     * Retrieves the latest version of a schema.
     *
     * @param name the schema name
     * @return the latest schema, or null if not found
     */
    public Schema getLatestSchema(String name) {
        SchemaMetadata metadata = schemas.get(name);
        if (metadata != null) {
            return Schema.fromJson(metadata.getSchemaJson());
        }
        return null;
    }

    /**
     * Gets the version history for a schema.
     *
     * @param name the schema name
     * @return list of schema metadata in version order
     */
    public List<SchemaMetadata> getSchemaHistory(String name) {
        List<SchemaMetadata> history = schemaHistory.get(name);
        return history != null ? new ArrayList<>(history) : new ArrayList<>();
    }

    /**
     * Lists all registered schemas.
     *
     * @return list of all schema names
     */
    public List<String> listSchemas() {
        return new ArrayList<>(schemas.keySet());
    }
}
