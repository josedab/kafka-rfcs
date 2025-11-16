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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Result of schema registration attempt.
 */
public class SchemaRegistrationResult {
    private final boolean success;
    private final String schemaId;
    private final List<String> errors;

    private SchemaRegistrationResult(boolean success, String schemaId, List<String> errors) {
        this.success = success;
        this.schemaId = schemaId;
        this.errors = new ArrayList<>(errors);
    }

    public static SchemaRegistrationResult success(String schemaId) {
        return new SchemaRegistrationResult(true, schemaId, Collections.emptyList());
    }

    public static SchemaRegistrationResult failure(String error) {
        return new SchemaRegistrationResult(false, null, Collections.singletonList(error));
    }

    public static SchemaRegistrationResult failure(List<String> errors) {
        return new SchemaRegistrationResult(false, null, errors);
    }

    public boolean isSuccess() {
        return success;
    }

    public String getSchemaId() {
        return schemaId;
    }

    public List<String> getErrors() {
        return new ArrayList<>(errors);
    }

    @Override
    public String toString() {
        return success ?
                "SchemaRegistrationResult{success=true, schemaId='" + schemaId + "'}" :
                "SchemaRegistrationResult{success=false, errors=" + errors + "}";
    }
}
