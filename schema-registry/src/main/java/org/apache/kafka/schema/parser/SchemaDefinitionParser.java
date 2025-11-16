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
package org.apache.kafka.schema.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import org.apache.kafka.schema.model.CompatibilityMode;
import org.apache.kafka.schema.model.Field;
import org.apache.kafka.schema.model.FieldType;
import org.apache.kafka.schema.model.Schema;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Parser for schema definition files in YAML or JSON format.
 */
public class SchemaDefinitionParser {
    private final ObjectMapper yamlMapper = new ObjectMapper(new YAMLFactory());
    private final ObjectMapper jsonMapper = new ObjectMapper();

    /**
     * Parses schema definitions from a YAML file.
     *
     * @param file the YAML file to parse
     * @return list of schemas
     * @throws IOException if parsing fails
     */
    public List<Schema> parseYaml(File file) throws IOException {
        return parseYaml(yamlMapper.readTree(file));
    }

    /**
     * Parses schema definitions from a YAML file path.
     *
     * @param path the path to the YAML file
     * @return list of schemas
     * @throws IOException if parsing fails
     */
    public List<Schema> parseYaml(Path path) throws IOException {
        return parseYaml(Files.newInputStream(path));
    }

    /**
     * Parses schema definitions from a YAML input stream.
     *
     * @param inputStream the input stream
     * @return list of schemas
     * @throws IOException if parsing fails
     */
    public List<Schema> parseYaml(InputStream inputStream) throws IOException {
        return parseYaml(yamlMapper.readTree(inputStream));
    }

    /**
     * Parses schema definitions from a YAML string.
     *
     * @param yaml the YAML content
     * @return list of schemas
     * @throws IOException if parsing fails
     */
    public List<Schema> parseYamlString(String yaml) throws IOException {
        return parseYaml(yamlMapper.readTree(yaml));
    }

    private List<Schema> parseYaml(JsonNode root) {
        List<Schema> schemas = new ArrayList<>();
        String namespace = root.has("namespace") ? root.get("namespace").asText() : "";

        JsonNode schemasNode = root.get("schemas");
        if (schemasNode != null && schemasNode.isArray()) {
            for (JsonNode schemaNode : schemasNode) {
                schemas.add(parseSchema(schemaNode, namespace));
            }
        }

        return schemas;
    }

    /**
     * Parses schema definitions from a JSON file.
     *
     * @param file the JSON file to parse
     * @return list of schemas
     * @throws IOException if parsing fails
     */
    public List<Schema> parseJson(File file) throws IOException {
        return parseJson(jsonMapper.readTree(file));
    }

    /**
     * Parses schema definitions from a JSON string.
     *
     * @param json the JSON content
     * @return list of schemas
     * @throws IOException if parsing fails
     */
    public List<Schema> parseJsonString(String json) throws IOException {
        return parseJson(jsonMapper.readTree(json));
    }

    private List<Schema> parseJson(JsonNode root) {
        List<Schema> schemas = new ArrayList<>();
        String namespace = root.has("namespace") ? root.get("namespace").asText() : "";

        JsonNode schemasNode = root.get("schemas");
        if (schemasNode != null && schemasNode.isArray()) {
            for (JsonNode schemaNode : schemasNode) {
                schemas.add(parseSchema(schemaNode, namespace));
            }
        }

        return schemas;
    }

    private Schema parseSchema(JsonNode node, String defaultNamespace) {
        String name = node.get("name").asText();
        String namespace = node.has("namespace") ? node.get("namespace").asText() : defaultNamespace;
        String topic = node.has("topic") ? node.get("topic").asText() : name.toLowerCase() + "-events";
        String partitionKey = node.has("partitionKey") ? node.get("partitionKey").asText() : "id";
        int version = node.has("version") ? node.get("version").asInt() : 1;

        CompatibilityMode compatibilityMode = CompatibilityMode.BACKWARD;
        if (node.has("evolution")) {
            JsonNode evolutionNode = node.get("evolution");
            if (evolutionNode.has("compatibility")) {
                compatibilityMode = CompatibilityMode.valueOf(
                        evolutionNode.get("compatibility").asText().toUpperCase());
            }
        }

        Schema.Builder builder = Schema.builder(name)
                .namespace(namespace)
                .topic(topic)
                .partitionKey(partitionKey)
                .version(version)
                .compatibilityMode(compatibilityMode);

        // Parse fields
        JsonNode fieldsNode = node.get("fields");
        if (fieldsNode != null && fieldsNode.isArray()) {
            for (JsonNode fieldNode : fieldsNode) {
                builder.addField(parseField(fieldNode));
            }
        }

        return builder.build();
    }

    private Field parseField(JsonNode node) {
        String name = node.get("name").asText();
        String typeStr = node.get("type").asText();
        FieldType type = parseFieldType(typeStr);

        Field.Builder builder = Field.builder(name, type);

        if (node.has("required")) {
            builder.required(node.get("required").asBoolean());
        }

        if (node.has("default")) {
            builder.defaultValue(parseDefaultValue(node.get("default"), type));
        }

        if (node.has("reference")) {
            builder.reference(node.get("reference").asText());
        }

        if (node.has("values") && type == FieldType.ENUM) {
            List<String> enumValues = new ArrayList<>();
            for (JsonNode valueNode : node.get("values")) {
                enumValues.add(valueNode.asText());
            }
            builder.enumValues(enumValues);
        }

        if (node.has("valueType") && type == FieldType.MAP) {
            builder.valueType(parseFieldType(node.get("valueType").asText()));
        }

        if (node.has("items") && type == FieldType.ARRAY) {
            JsonNode itemsNode = node.get("items");
            if (itemsNode.has("type")) {
                // Complex items type (e.g., record)
                builder.itemsType(parseField(itemsNode));
            } else {
                // Simple items type
                FieldType itemType = parseFieldType(itemsNode.asText());
                builder.itemsType(Field.builder("item", itemType).build());
            }
        }

        if (node.has("fields") && type == FieldType.RECORD) {
            List<Field> recordFields = new ArrayList<>();
            for (JsonNode fieldNode : node.get("fields")) {
                recordFields.add(parseField(fieldNode));
            }
            builder.recordFields(recordFields);
        }

        return builder.build();
    }

    private FieldType parseFieldType(String typeStr) {
        // Handle decimal with precision/scale
        if (typeStr.startsWith("decimal")) {
            return FieldType.DECIMAL;
        }

        switch (typeStr.toLowerCase()) {
            case "string":
                return FieldType.STRING;
            case "int":
            case "integer":
                return FieldType.INT;
            case "long":
                return FieldType.LONG;
            case "float":
                return FieldType.FLOAT;
            case "double":
                return FieldType.DOUBLE;
            case "boolean":
            case "bool":
                return FieldType.BOOLEAN;
            case "timestamp":
            case "datetime":
                return FieldType.TIMESTAMP;
            case "decimal":
                return FieldType.DECIMAL;
            case "enum":
                return FieldType.ENUM;
            case "array":
            case "list":
                return FieldType.ARRAY;
            case "map":
            case "object":
                return FieldType.MAP;
            case "record":
                return FieldType.RECORD;
            default:
                throw new IllegalArgumentException("Unknown field type: " + typeStr);
        }
    }

    private Object parseDefaultValue(JsonNode node, FieldType type) {
        if (node.isNull()) {
            return null;
        }

        switch (type) {
            case STRING:
            case ENUM:
                return node.asText();
            case INT:
                return node.asInt();
            case LONG:
                return node.asLong();
            case FLOAT:
            case DOUBLE:
                return node.asDouble();
            case BOOLEAN:
                return node.asBoolean();
            case TIMESTAMP:
                // Handle special "now()" function
                if (node.asText().equals("now()")) {
                    return "now()";
                }
                return node.asText();
            default:
                return node.toString();
        }
    }
}
