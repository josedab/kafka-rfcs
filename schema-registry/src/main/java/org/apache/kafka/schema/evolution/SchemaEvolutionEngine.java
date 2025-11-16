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
package org.apache.kafka.schema.evolution;

import org.apache.kafka.schema.model.CompatibilityMode;
import org.apache.kafka.schema.model.Field;
import org.apache.kafka.schema.model.Migration;
import org.apache.kafka.schema.model.Schema;

/**
 * Engine for checking schema compatibility and generating migrations.
 */
public class SchemaEvolutionEngine {

    /**
     * Checks compatibility between two schema versions.
     *
     * @param oldSchema the existing schema
     * @param newSchema the new schema to validate
     * @return compatibility result
     */
    public CompatibilityResult checkCompatibility(Schema oldSchema, Schema newSchema) {
        CompatibilityMode mode = newSchema.getCompatibilityMode();

        switch (mode) {
            case BACKWARD:
                return checkBackwardCompatibility(oldSchema, newSchema);
            case FORWARD:
                return checkForwardCompatibility(oldSchema, newSchema);
            case FULL:
                return checkFullCompatibility(oldSchema, newSchema);
            case NONE:
                return CompatibilityResult.compatible();
            default:
                throw new IllegalArgumentException("Unknown compatibility mode: " + mode);
        }
    }

    /**
     * Checks backward compatibility: new schema can read old data.
     */
    private CompatibilityResult checkBackwardCompatibility(Schema oldSchema, Schema newSchema) {
        // New schema can read old data
        for (Field oldField : oldSchema.getFields()) {
            if (oldField.isRequired()) {
                Field newField = newSchema.getField(oldField.getName()).orElse(null);
                if (newField == null) {
                    return CompatibilityResult.incompatible(
                            "Required field removed: " + oldField.getName());
                }
                if (!isTypeCompatible(oldField.getType(), newField.getType())) {
                    return CompatibilityResult.incompatible(
                            "Type changed for field: " + oldField.getName());
                }
            }
        }

        // New fields must have defaults
        for (Field newField : newSchema.getFields()) {
            if (!oldSchema.hasField(newField.getName())) {
                if (newField.isRequired() && !newField.hasDefault()) {
                    return CompatibilityResult.incompatible(
                            "New required field without default: " + newField.getName());
                }
            }
        }

        return CompatibilityResult.compatible();
    }

    /**
     * Checks forward compatibility: old schema can read new data.
     */
    private CompatibilityResult checkForwardCompatibility(Schema oldSchema, Schema newSchema) {
        // Old schema can read new data
        for (Field newField : newSchema.getFields()) {
            if (newField.isRequired()) {
                Field oldField = oldSchema.getField(newField.getName()).orElse(null);
                if (oldField == null) {
                    return CompatibilityResult.incompatible(
                            "New required field added: " + newField.getName());
                }
                if (!isTypeCompatible(newField.getType(), oldField.getType())) {
                    return CompatibilityResult.incompatible(
                            "Type changed for field: " + newField.getName());
                }
            }
        }

        // Removed fields must have defaults in old schema
        for (Field oldField : oldSchema.getFields()) {
            if (!newSchema.hasField(oldField.getName())) {
                if (oldField.isRequired() && !oldField.hasDefault()) {
                    return CompatibilityResult.incompatible(
                            "Required field removed without default: " + oldField.getName());
                }
            }
        }

        return CompatibilityResult.compatible();
    }

    /**
     * Checks full compatibility: both backward and forward.
     */
    private CompatibilityResult checkFullCompatibility(Schema oldSchema, Schema newSchema) {
        CompatibilityResult backward = checkBackwardCompatibility(oldSchema, newSchema);
        if (!backward.isCompatible()) {
            return backward;
        }

        CompatibilityResult forward = checkForwardCompatibility(oldSchema, newSchema);
        if (!forward.isCompatible()) {
            return forward;
        }

        return CompatibilityResult.compatible();
    }

    /**
     * Checks if two field types are compatible.
     */
    private boolean isTypeCompatible(
            org.apache.kafka.schema.model.FieldType oldType,
            org.apache.kafka.schema.model.FieldType newType) {
        // For now, types must be exactly the same
        // Could be extended to allow compatible type promotions (e.g., int -> long)
        return oldType == newType;
    }

    /**
     * Generates a migration from one schema version to another.
     *
     * @param from the source schema
     * @param to the target schema
     * @return migration with transformation steps
     */
    public Migration generateMigration(Schema from, Schema to) {
        Migration migration = new Migration(from.getVersion(), to.getVersion());

        // Handle removed fields
        for (Field oldField : from.getFields()) {
            if (!to.hasField(oldField.getName())) {
                migration.addStep(new Migration.RemoveFieldStep(oldField.getName()));
            }
        }

        // Handle added fields
        for (Field newField : to.getFields()) {
            if (!from.hasField(newField.getName())) {
                migration.addStep(new Migration.AddFieldStep(
                        newField.getName(),
                        newField.getDefaultValue()));
            }
        }

        // Handle type changes
        for (Field newField : to.getFields()) {
            Field oldField = from.getField(newField.getName()).orElse(null);
            if (oldField != null && !oldField.getType().equals(newField.getType())) {
                migration.addStep(new Migration.TypeChangeStep(
                        newField.getName(),
                        oldField.getType(),
                        newField.getType()));
            }
        }

        return migration;
    }
}
