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
package org.apache.kafka.connect.cdc.filter;

import org.apache.kafka.connect.cdc.ChangeEvent;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Engine for filtering and transforming CDC events.
 */
public class CDCFilterEngine {
    private final List<Filter> filters;
    private final List<Transformer> transformers;

    public CDCFilterEngine() {
        this.filters = new ArrayList<>();
        this.transformers = new ArrayList<>();
    }

    public void addFilter(Filter filter) {
        filters.add(filter);
    }

    public void addTransformer(Transformer transformer) {
        transformers.add(transformer);
    }

    /**
     * Process a change event through filters and transformers.
     */
    public ChangeEvent processChange(ChangeEvent event) {
        // Apply filters
        for (Filter filter : filters) {
            if (!filter.accept(event)) {
                return null; // Filtered out
            }
        }

        // Apply transformations
        ChangeEvent transformed = event;
        for (Transformer transformer : transformers) {
            transformed = transformer.transform(transformed);
        }

        return transformed;
    }

    /**
     * Filter interface for accepting/rejecting events.
     */
    public interface Filter {
        boolean accept(ChangeEvent event);
    }

    /**
     * Transformer interface for modifying events.
     */
    public interface Transformer {
        ChangeEvent transform(ChangeEvent event);
    }

    /**
     * Filter events by table name.
     */
    public static class TableFilter implements Filter {
        private final Set<String> includedTables;
        private final Set<String> excludedTables;

        public TableFilter(Set<String> includedTables, Set<String> excludedTables) {
            this.includedTables = includedTables;
            this.excludedTables = excludedTables;
        }

        @Override
        public boolean accept(ChangeEvent event) {
            String table = event.getTableName();

            if (!includedTables.isEmpty() && !includedTables.contains(table)) {
                return false;
            }

            if (excludedTables.contains(table)) {
                return false;
            }

            return true;
        }
    }

    /**
     * Filter events by operation type.
     */
    public static class OperationFilter implements Filter {
        private final Set<String> allowedOperations;

        public OperationFilter(Set<String> allowedOperations) {
            this.allowedOperations = allowedOperations;
        }

        @Override
        public boolean accept(ChangeEvent event) {
            return allowedOperations.contains(event.getOperation().name().toLowerCase());
        }
    }

    /**
     * Filter to include only specific columns.
     */
    public static class ColumnFilter implements Filter {
        private final Map<String, Set<String>> includedColumns;

        public ColumnFilter(Map<String, Set<String>> includedColumns) {
            this.includedColumns = includedColumns;
        }

        @Override
        public boolean accept(ChangeEvent event) {
            Set<String> allowed = includedColumns.get(event.getTableName());

            if (allowed != null && event.getAfter() != null) {
                // Filter columns
                Map<String, Object> filtered = new HashMap<>();
                for (String column : allowed) {
                    if (event.getAfter().containsKey(column)) {
                        filtered.put(column, event.getAfter().get(column));
                    }
                }
                event.setAfter(filtered);
            }

            return true;
        }
    }

    /**
     * Transformer to mask sensitive data.
     */
    public static class MaskingTransformer implements Transformer {
        private final Map<String, List<String>> sensitiveColumns;

        public MaskingTransformer(Map<String, List<String>> sensitiveColumns) {
            this.sensitiveColumns = sensitiveColumns;
        }

        @Override
        public ChangeEvent transform(ChangeEvent event) {
            List<String> columns = sensitiveColumns.get(event.getTableName());

            if (columns != null) {
                for (String column : columns) {
                    maskColumn(event.getAfter(), column);
                    maskColumn(event.getBefore(), column);
                }
            }

            return event;
        }

        private void maskColumn(Map<String, Object> data, String column) {
            if (data != null && data.containsKey(column)) {
                Object value = data.get(column);
                data.put(column, mask(value));
            }
        }

        private Object mask(Object value) {
            if (value instanceof String) {
                String str = (String) value;
                return str.replaceAll(".", "*");
            }
            return "***";
        }
    }

    /**
     * Transformer to rename columns.
     */
    public static class ColumnRenameTransformer implements Transformer {
        private final Map<String, String> columnMapping;

        public ColumnRenameTransformer(Map<String, String> columnMapping) {
            this.columnMapping = columnMapping;
        }

        @Override
        public ChangeEvent transform(ChangeEvent event) {
            renameColumns(event.getAfter());
            renameColumns(event.getBefore());
            return event;
        }

        private void renameColumns(Map<String, Object> data) {
            if (data != null) {
                for (Map.Entry<String, String> entry : columnMapping.entrySet()) {
                    String oldName = entry.getKey();
                    String newName = entry.getValue();

                    if (data.containsKey(oldName)) {
                        Object value = data.remove(oldName);
                        data.put(newName, value);
                    }
                }
            }
        }
    }
}
