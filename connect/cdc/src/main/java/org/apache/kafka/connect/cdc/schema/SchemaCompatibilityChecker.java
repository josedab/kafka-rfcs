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
package org.apache.kafka.connect.cdc.schema;

/**
 * Checks compatibility between schema versions.
 */
public class SchemaCompatibilityChecker {

    /**
     * Check if two schemas are compatible.
     */
    public CompatibilityResult check(TableSchema oldSchema, TableSchema newSchema) {
        if (oldSchema == null) {
            // New table, always compatible
            return new CompatibilityResult(true, false);
        }

        boolean requiresMigration = false;

        // Check for removed columns
        for (TableSchema.Column oldColumn : oldSchema.getColumns()) {
            if (!newSchema.hasColumn(oldColumn.getName())) {
                requiresMigration = true;
            }
        }

        // Check for added columns
        for (TableSchema.Column newColumn : newSchema.getColumns()) {
            if (!oldSchema.hasColumn(newColumn.getName())) {
                requiresMigration = true;
                // Check if new column has default value (required for compatibility)
                if (newColumn.getDefaultValue() == null) {
                    return new CompatibilityResult(false, false);
                }
            }
        }

        // Check for type changes
        for (TableSchema.Column newColumn : newSchema.getColumns()) {
            TableSchema.Column oldColumn = oldSchema.getColumn(newColumn.getName());
            if (oldColumn != null && !isTypeCompatible(oldColumn.getType(), newColumn.getType())) {
                return new CompatibilityResult(false, false);
            }
        }

        return new CompatibilityResult(true, requiresMigration);
    }

    private boolean isTypeCompatible(String oldType, String newType) {
        // Check if type change is compatible
        if (oldType.equals(newType)) {
            return true;
        }

        // Allow widening conversions
        if (oldType.equals("INT") && newType.equals("BIGINT")) {
            return true;
        }
        if (oldType.equals("FLOAT") && newType.equals("DOUBLE")) {
            return true;
        }

        return false;
    }

    /**
     * Result of compatibility check.
     */
    public static class CompatibilityResult {
        private final boolean compatible;
        private final boolean requiresMigration;

        public CompatibilityResult(boolean compatible, boolean requiresMigration) {
            this.compatible = compatible;
            this.requiresMigration = requiresMigration;
        }

        public boolean isCompatible() {
            return compatible;
        }

        public boolean requiresMigration() {
            return requiresMigration;
        }
    }
}
