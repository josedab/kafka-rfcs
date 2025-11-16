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
import org.apache.kafka.schema.model.FieldType;
import org.apache.kafka.schema.model.Migration;
import org.apache.kafka.schema.model.Schema;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SchemaEvolutionEngineTest {

    private final SchemaEvolutionEngine engine = new SchemaEvolutionEngine();

    @Test
    void testBackwardCompatibleAddOptionalField() {
        Schema v1 = Schema.builder("UserEvent")
                .namespace("com.example")
                .topic("user-events")
                .partitionKey("userId")
                .version(1)
                .compatibilityMode(CompatibilityMode.BACKWARD)
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .build();

        Schema v2 = Schema.builder("UserEvent")
                .namespace("com.example")
                .topic("user-events")
                .partitionKey("userId")
                .version(2)
                .compatibilityMode(CompatibilityMode.BACKWARD)
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .addField(Field.builder("email", FieldType.STRING).defaultValue("").build())
                .build();

        CompatibilityResult result = engine.checkCompatibility(v1, v2);
        assertTrue(result.isCompatible());
    }

    @Test
    void testBackwardIncompatibleRemoveRequiredField() {
        Schema v1 = Schema.builder("UserEvent")
                .namespace("com.example")
                .topic("user-events")
                .partitionKey("userId")
                .version(1)
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .addField(Field.builder("name", FieldType.STRING).required(true).build())
                .build();

        Schema v2 = Schema.builder("UserEvent")
                .namespace("com.example")
                .topic("user-events")
                .partitionKey("userId")
                .version(2)
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .build();

        CompatibilityResult result = engine.checkCompatibility(v1, v2);
        assertFalse(result.isCompatible());
        assertTrue(result.getReason().contains("Required field removed"));
    }

    @Test
    void testGenerateMigration() {
        Schema v1 = Schema.builder("UserEvent")
                .namespace("com.example")
                .topic("user-events")
                .partitionKey("userId")
                .version(1)
                .addField(Field.builder("userId", FieldType.STRING).build())
                .build();

        Schema v2 = Schema.builder("UserEvent")
                .namespace("com.example")
                .topic("user-events")
                .partitionKey("userId")
                .version(2)
                .addField(Field.builder("userId", FieldType.STRING).build())
                .addField(Field.builder("email", FieldType.STRING).defaultValue("").build())
                .build();

        Migration migration = engine.generateMigration(v1, v2);
        assertNotNull(migration);
        assertEquals(1, migration.getFromVersion());
        assertEquals(2, migration.getToVersion());
        assertFalse(migration.getSteps().isEmpty());
    }
}
