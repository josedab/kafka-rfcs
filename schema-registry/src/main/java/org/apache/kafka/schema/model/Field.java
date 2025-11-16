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

import java.util.List;
import java.util.Objects;

/**
 * Represents a field in a schema definition.
 */
public class Field {
    private final String name;
    private final FieldType type;
    private final boolean required;
    private final Object defaultValue;
    private final String reference;
    private final List<String> enumValues;
    private final FieldType valueType; // For maps
    private final Field itemsType; // For arrays
    private final List<Field> recordFields; // For nested records

    private Field(Builder builder) {
        this.name = Objects.requireNonNull(builder.name, "Field name cannot be null");
        this.type = Objects.requireNonNull(builder.type, "Field type cannot be null");
        this.required = builder.required;
        this.defaultValue = builder.defaultValue;
        this.reference = builder.reference;
        this.enumValues = builder.enumValues;
        this.valueType = builder.valueType;
        this.itemsType = builder.itemsType;
        this.recordFields = builder.recordFields;
    }

    public String getName() {
        return name;
    }

    public FieldType getType() {
        return type;
    }

    public boolean isRequired() {
        return required;
    }

    public boolean hasDefault() {
        return defaultValue != null;
    }

    public Object getDefaultValue() {
        return defaultValue;
    }

    public String getReference() {
        return reference;
    }

    public List<String> getEnumValues() {
        return enumValues;
    }

    public FieldType getValueType() {
        return valueType;
    }

    public Field getItemsType() {
        return itemsType;
    }

    public List<Field> getRecordFields() {
        return recordFields;
    }

    public static Builder builder(String name, FieldType type) {
        return new Builder(name, type);
    }

    public static class Builder {
        private final String name;
        private final FieldType type;
        private boolean required = false;
        private Object defaultValue;
        private String reference;
        private List<String> enumValues;
        private FieldType valueType;
        private Field itemsType;
        private List<Field> recordFields;

        public Builder(String name, FieldType type) {
            this.name = name;
            this.type = type;
        }

        public Builder required(boolean required) {
            this.required = required;
            return this;
        }

        public Builder defaultValue(Object defaultValue) {
            this.defaultValue = defaultValue;
            return this;
        }

        public Builder reference(String reference) {
            this.reference = reference;
            return this;
        }

        public Builder enumValues(List<String> enumValues) {
            this.enumValues = enumValues;
            return this;
        }

        public Builder valueType(FieldType valueType) {
            this.valueType = valueType;
            return this;
        }

        public Builder itemsType(Field itemsType) {
            this.itemsType = itemsType;
            return this;
        }

        public Builder recordFields(List<Field> recordFields) {
            this.recordFields = recordFields;
            return this;
        }

        public Field build() {
            return new Field(this);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Field field = (Field) o;
        return required == field.required &&
                Objects.equals(name, field.name) &&
                type == field.type &&
                Objects.equals(defaultValue, field.defaultValue);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, type, required, defaultValue);
    }

    @Override
    public String toString() {
        return "Field{" +
                "name='" + name + '\'' +
                ", type=" + type +
                ", required=" + required +
                ", defaultValue=" + defaultValue +
                '}';
    }
}
