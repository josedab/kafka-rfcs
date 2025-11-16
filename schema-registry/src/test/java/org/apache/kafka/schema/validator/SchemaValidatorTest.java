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
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SchemaValidatorTest {

    private final SchemaValidator validator = new SchemaValidator();

    @Test
    void testValidSchema() {
        Schema schema = Schema.builder("UserEvent")
                .namespace("com.example.events")
                .topic("user-events")
                .partitionKey("userId")
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .addField(Field.builder("eventType", FieldType.STRING).build())
                .build();

        ValidationResult result = validator.validate(schema);
        assertTrue(result.isValid());
    }

    @Test
    void testSchemaWithoutName() {
        Schema schema = Schema.builder(null)
                .namespace("com.example.events")
                .topic("user-events")
                .build();

        assertThrows(NullPointerException.class, () -> validator.validate(schema));
    }

    @Test
    void testSchemaWithoutFields() {
        Schema schema = Schema.builder("UserEvent")
                .namespace("com.example.events")
                .topic("user-events")
                .build();

        ValidationResult result = validator.validate(schema);
        assertFalse(result.isValid());
        assertTrue(result.getErrors().stream()
                .anyMatch(e -> e.contains("at least one field")));
    }

    @Test
    void testInvalidPartitionKey() {
        Schema schema = Schema.builder("UserEvent")
                .namespace("com.example.events")
                .topic("user-events")
                .partitionKey("nonExistentField")
                .addField(Field.builder("userId", FieldType.STRING).build())
                .build();

        ValidationResult result = validator.validate(schema);
        assertFalse(result.isValid());
        assertTrue(result.getErrors().stream()
                .anyMatch(e -> e.contains("Partition key")));
    }
}
