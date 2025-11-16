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

import java.util.ArrayList;
import java.util.List;

/**
 * Represents a migration from one schema version to another.
 */
public class Migration {
    private final int fromVersion;
    private final int toVersion;
    private final List<MigrationStep> steps;

    public Migration(int fromVersion, int toVersion) {
        this.fromVersion = fromVersion;
        this.toVersion = toVersion;
        this.steps = new ArrayList<>();
    }

    public int getFromVersion() {
        return fromVersion;
    }

    public int getToVersion() {
        return toVersion;
    }

    public List<MigrationStep> getSteps() {
        return new ArrayList<>(steps);
    }

    public void addStep(MigrationStep step) {
        steps.add(step);
    }

    /**
     * Base interface for migration steps.
     */
    public interface MigrationStep {
        void apply(Object record);
    }

    /**
     * Step to remove a field from records.
     */
    public static class RemoveFieldStep implements MigrationStep {
        private final String fieldName;

        public RemoveFieldStep(String fieldName) {
            this.fieldName = fieldName;
        }

        public String getFieldName() {
            return fieldName;
        }

        @Override
        public void apply(Object record) {
            // Implementation would remove the field from the record
        }
    }

    /**
     * Step to add a field to records with a default value.
     */
    public static class AddFieldStep implements MigrationStep {
        private final String fieldName;
        private final Object defaultValue;

        public AddFieldStep(String fieldName, Object defaultValue) {
            this.fieldName = fieldName;
            this.defaultValue = defaultValue;
        }

        public String getFieldName() {
            return fieldName;
        }

        public Object getDefaultValue() {
            return defaultValue;
        }

        @Override
        public void apply(Object record) {
            // Implementation would add the field with default value
        }
    }

    /**
     * Step to change the type of a field.
     */
    public static class TypeChangeStep implements MigrationStep {
        private final String fieldName;
        private final FieldType oldType;
        private final FieldType newType;

        public TypeChangeStep(String fieldName, FieldType oldType, FieldType newType) {
            this.fieldName = fieldName;
            this.oldType = oldType;
            this.newType = newType;
        }

        public String getFieldName() {
            return fieldName;
        }

        public FieldType getOldType() {
            return oldType;
        }

        public FieldType getNewType() {
            return newType;
        }

        @Override
        public void apply(Object record) {
            // Implementation would convert the field value to new type
        }
    }
}
