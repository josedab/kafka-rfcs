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

import org.apache.kafka.schema.model.Field;
import org.apache.kafka.schema.model.FieldType;
import org.apache.kafka.schema.model.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class EmbeddedSchemaRegistryTest {

    private EmbeddedSchemaRegistry registry;

    @BeforeEach
    void setUp() {
        registry = new EmbeddedSchemaRegistry();
    }

    @Test
    void testRegisterValidSchema() {
        Schema schema = Schema.builder("UserEvent")
                .namespace("com.example.events")
                .topic("user-events")
                .partitionKey("userId")
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .build();

        SchemaRegistrationResult result = registry.register(schema);
        assertTrue(result.isSuccess());
        assertNotNull(result.getSchemaId());
    }

    @Test
    void testRegisterInvalidSchema() {
        Schema schema = Schema.builder("UserEvent")
                .namespace("com.example.events")
                .topic("user-events")
                .build(); // No fields

        SchemaRegistrationResult result = registry.register(schema);
        assertFalse(result.isSuccess());
        assertFalse(result.getErrors().isEmpty());
    }

    @Test
    void testGetLatestSchema() {
        Schema schema = Schema.builder("UserEvent")
                .namespace("com.example.events")
                .topic("user-events")
                .partitionKey("userId")
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .build();

        registry.register(schema);

        Schema retrieved = registry.getLatestSchema("UserEvent");
        assertNotNull(retrieved);
        assertEquals("UserEvent", retrieved.getName());
    }

    @Test
    void testListSchemas() {
        Schema schema1 = Schema.builder("UserEvent")
                .namespace("com.example.events")
                .topic("user-events")
                .partitionKey("userId")
                .addField(Field.builder("userId", FieldType.STRING).required(true).build())
                .build();

        Schema schema2 = Schema.builder("OrderEvent")
                .namespace("com.example.events")
                .topic("order-events")
                .partitionKey("orderId")
                .addField(Field.builder("orderId", FieldType.STRING).required(true).build())
                .build();

        registry.register(schema1);
        registry.register(schema2);

        assertEquals(2, registry.listSchemas().size());
        assertTrue(registry.listSchemas().contains("UserEvent"));
        assertTrue(registry.listSchemas().contains("OrderEvent"));
    }
}
