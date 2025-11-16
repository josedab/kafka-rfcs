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

import java.util.List;

/**
 * Represents the schema of a database table.
 */
public class TableSchema {
    private final String database;
    private final String table;
    private final List<Column> columns;
    private final String primaryKey;

    public TableSchema(String database, String table, List<Column> columns, String primaryKey) {
        this.database = database;
        this.table = table;
        this.columns = columns;
        this.primaryKey = primaryKey;
    }

    public String getDatabase() {
        return database;
    }

    public String getTable() {
        return table;
    }

    public List<Column> getColumns() {
        return columns;
    }

    public String getPrimaryKey() {
        return primaryKey;
    }

    public boolean hasColumn(String name) {
        return columns.stream().anyMatch(c -> c.getName().equals(name));
    }

    public Column getColumn(String name) {
        return columns.stream()
            .filter(c -> c.getName().equals(name))
            .findFirst()
            .orElse(null);
    }

    public static class Column {
        private final String name;
        private final String type;
        private final Object defaultValue;

        public Column(String name, String type, Object defaultValue) {
            this.name = name;
            this.type = type;
            this.defaultValue = defaultValue;
        }

        public String getName() {
            return name;
        }

        public String getType() {
            return type;
        }

        public Object getDefaultValue() {
            return defaultValue;
        }
    }
}
