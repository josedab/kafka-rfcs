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
package org.apache.kafka.schema.validator;

import org.apache.kafka.schema.model.Field;
import org.apache.kafka.schema.model.FieldType;
import org.apache.kafka.schema.model.Schema;

import java.util.ArrayList;
import java.util.List;

/**
 * Validates schema definitions for correctness.
 */
public class SchemaValidator {

    /**
     * Validates a schema definition.
     *
     * @param schema the schema to validate
     * @return validation result
     */
    public ValidationResult validate(Schema schema) {
        List<String> errors = new ArrayList<>();

        // Validate basic properties
        if (schema.getName() == null || schema.getName().isEmpty()) {
            errors.add("Schema name is required");
        }

        if (schema.getNamespace() == null || schema.getNamespace().isEmpty()) {
            errors.add("Schema namespace is required");
        }

        if (schema.getTopic() == null || schema.getTopic().isEmpty()) {
            errors.add("Schema topic is required");
        }

        if (schema.getFields().isEmpty()) {
            errors.add("Schema must have at least one field");
        }

        // Validate partition key exists
        if (schema.getPartitionKey() != null && !schema.getPartitionKey().isEmpty()) {
            if (!schema.hasField(schema.getPartitionKey())) {
                errors.add("Partition key field '" + schema.getPartitionKey() +
                        "' does not exist in schema");
            }
        }

        // Validate each field
        for (Field field : schema.getFields()) {
            validateField(field, errors);
        }

        return errors.isEmpty() ? ValidationResult.success() :
                ValidationResult.failure(errors);
    }

    private void validateField(Field field, List<String> errors) {
        if (field.getName() == null || field.getName().isEmpty()) {
            errors.add("Field name is required");
            return;
        }

        if (field.getType() == null) {
            errors.add("Field '" + field.getName() + "' must have a type");
            return;
        }

        // Validate enum fields have values
        if (field.getType() == FieldType.ENUM) {
            if (field.getEnumValues() == null || field.getEnumValues().isEmpty()) {
                errors.add("Enum field '" + field.getName() + "' must have enum values");
            }
        }

        // Validate map fields have value type
        if (field.getType() == FieldType.MAP) {
            if (field.getValueType() == null) {
                errors.add("Map field '" + field.getName() + "' must have a value type");
            }
        }

        // Validate array fields have items type
        if (field.getType() == FieldType.ARRAY) {
            if (field.getItemsType() == null) {
                errors.add("Array field '" + field.getName() + "' must have an items type");
            }
        }

        // Validate record fields have nested fields
        if (field.getType() == FieldType.RECORD) {
            if (field.getRecordFields() == null || field.getRecordFields().isEmpty()) {
                errors.add("Record field '" + field.getName() + "' must have nested fields");
            } else {
                // Recursively validate nested fields
                for (Field nestedField : field.getRecordFields()) {
                    validateField(nestedField, errors);
                }
            }
        }
    }
}
