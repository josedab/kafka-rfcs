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
package org.apache.kafka.schema.codegen;

import org.apache.kafka.schema.model.Field;
import org.apache.kafka.schema.model.FieldType;
import org.apache.kafka.schema.model.Schema;

import java.util.stream.Collectors;

/**
 * Generates Java code from schema definitions.
 */
public class JavaGenerator implements LanguageGenerator {

    @Override
    public String generateDataClass(Schema schema) {
        StringBuilder sb = new StringBuilder();

        // Package declaration
        sb.append("package ").append(schema.getNamespace()).append(";\n\n");

        // Imports
        sb.append("import com.fasterxml.jackson.annotation.*;\n");
        sb.append("import java.time.Instant;\n");
        sb.append("import java.util.Map;\n");
        sb.append("import java.util.List;\n");
        sb.append("import java.util.Objects;\n\n");

        // Class declaration
        sb.append("/**\n");
        sb.append(" * Generated from schema: ").append(schema.getName()).append("\n");
        sb.append(" * Topic: ").append(schema.getTopic()).append("\n");
        sb.append(" */\n");
        sb.append("@JsonIgnoreProperties(ignoreUnknown = true)\n");
        sb.append("public class ").append(schema.getName()).append(" {\n");

        // Fields
        for (Field field : schema.getFields()) {
            sb.append("    private ")
                    .append(javaType(field.getType()))
                    .append(" ")
                    .append(field.getName())
                    .append(";\n");
        }

        // Default constructor
        sb.append("\n    public ").append(schema.getName()).append("() {}\n\n");

        // Constructor with all fields
        sb.append("    public ").append(schema.getName()).append("(");
        String params = schema.getFields().stream()
                .map(f -> javaType(f.getType()) + " " + f.getName())
                .collect(Collectors.joining(", "));
        sb.append(params).append(") {\n");

        for (Field field : schema.getFields()) {
            sb.append("        this.").append(field.getName())
                    .append(" = ").append(field.getName()).append(";\n");
        }
        sb.append("    }\n\n");

        // Getters and setters
        for (Field field : schema.getFields()) {
            String fieldName = field.getName();
            String capitalizedName = capitalize(fieldName);
            String javaType = javaType(field.getType());

            // Getter
            sb.append("    public ").append(javaType)
                    .append(" get").append(capitalizedName)
                    .append("() {\n");
            sb.append("        return ").append(fieldName).append(";\n");
            sb.append("    }\n\n");

            // Setter
            sb.append("    public void set")
                    .append(capitalizedName)
                    .append("(").append(javaType)
                    .append(" ").append(fieldName).append(") {\n");
            sb.append("        this.").append(fieldName)
                    .append(" = ").append(fieldName).append(";\n");
            sb.append("    }\n\n");
        }

        // equals, hashCode, toString
        sb.append("    @Override\n");
        sb.append("    public boolean equals(Object o) {\n");
        sb.append("        if (this == o) return true;\n");
        sb.append("        if (o == null || getClass() != o.getClass()) return false;\n");
        sb.append("        ").append(schema.getName()).append(" that = (")
                .append(schema.getName()).append(") o;\n");
        sb.append("        return Objects.equals(this, that);\n");
        sb.append("    }\n\n");

        sb.append("    @Override\n");
        sb.append("    public int hashCode() {\n");
        sb.append("        return Objects.hash(");
        sb.append(schema.getFields().stream()
                .map(Field::getName)
                .collect(Collectors.joining(", ")));
        sb.append(");\n");
        sb.append("    }\n\n");

        sb.append("    @Override\n");
        sb.append("    public String toString() {\n");
        sb.append("        return \"").append(schema.getName()).append("{\" +\n");
        for (int i = 0; i < schema.getFields().size(); i++) {
            Field field = schema.getFields().get(i);
            sb.append("                \"").append(field.getName()).append("=\" + ")
                    .append(field.getName());
            if (i < schema.getFields().size() - 1) {
                sb.append(" + \", \" +\n");
            } else {
                sb.append(" +\n");
            }
        }
        sb.append("                '}';\n");
        sb.append("    }\n");

        sb.append("}\n");
        return sb.toString();
    }

    @Override
    public String generateProducer(Schema schema) {
        return String.format(
                "package %s;\n\n" +
                        "import org.apache.kafka.clients.producer.*;\n" +
                        "import com.fasterxml.jackson.databind.ObjectMapper;\n" +
                        "import java.util.Properties;\n" +
                        "import java.util.concurrent.Future;\n\n" +
                        "/**\n" +
                        " * Type-safe producer for %s events.\n" +
                        " */\n" +
                        "public class %sProducer implements AutoCloseable {\n" +
                        "    private final KafkaProducer<String, String> producer;\n" +
                        "    private final ObjectMapper mapper = new ObjectMapper();\n" +
                        "    private static final String TOPIC = \"%s\";\n\n" +
                        "    public %sProducer(Properties props) {\n" +
                        "        props.put(\"key.serializer\",\n" +
                        "            \"org.apache.kafka.common.serialization.StringSerializer\");\n" +
                        "        props.put(\"value.serializer\",\n" +
                        "            \"org.apache.kafka.common.serialization.StringSerializer\");\n" +
                        "        this.producer = new KafkaProducer<>(props);\n" +
                        "    }\n\n" +
                        "    public Future<RecordMetadata> send(%s record) throws Exception {\n" +
                        "        String key = record.get%s();\n" +
                        "        String value = mapper.writeValueAsString(record);\n" +
                        "        return producer.send(new ProducerRecord<>(TOPIC, key, value));\n" +
                        "    }\n\n" +
                        "    @Override\n" +
                        "    public void close() {\n" +
                        "        producer.close();\n" +
                        "    }\n" +
                        "}\n",
                schema.getNamespace(),
                schema.getName(),
                schema.getName(),
                schema.getTopic(),
                schema.getName(),
                schema.getName(),
                capitalize(schema.getPartitionKey())
        );
    }

    @Override
    public String generateConsumer(Schema schema) {
        return String.format(
                "package %s;\n\n" +
                        "import org.apache.kafka.clients.consumer.*;\n" +
                        "import com.fasterxml.jackson.databind.ObjectMapper;\n" +
                        "import java.time.Duration;\n" +
                        "import java.util.*;\n" +
                        "import java.util.stream.Collectors;\n\n" +
                        "/**\n" +
                        " * Type-safe consumer for %s events.\n" +
                        " */\n" +
                        "public class %sConsumer implements AutoCloseable {\n" +
                        "    private final KafkaConsumer<String, String> consumer;\n" +
                        "    private final ObjectMapper mapper = new ObjectMapper();\n" +
                        "    private static final String TOPIC = \"%s\";\n\n" +
                        "    public %sConsumer(Properties props) {\n" +
                        "        props.put(\"key.deserializer\",\n" +
                        "            \"org.apache.kafka.common.serialization.StringDeserializer\");\n" +
                        "        props.put(\"value.deserializer\",\n" +
                        "            \"org.apache.kafka.common.serialization.StringDeserializer\");\n" +
                        "        this.consumer = new KafkaConsumer<>(props);\n" +
                        "    }\n\n" +
                        "    public void subscribe() {\n" +
                        "        consumer.subscribe(Collections.singletonList(TOPIC));\n" +
                        "    }\n\n" +
                        "    public List<%s> poll(Duration timeout) {\n" +
                        "        ConsumerRecords<String, String> records = consumer.poll(timeout);\n" +
                        "        List<%s> events = new ArrayList<>();\n" +
                        "        for (ConsumerRecord<String, String> record : records) {\n" +
                        "            try {\n" +
                        "                %s event = mapper.readValue(record.value(), %s.class);\n" +
                        "                events.add(event);\n" +
                        "            } catch (Exception e) {\n" +
                        "                // Handle deserialization error\n" +
                        "                e.printStackTrace();\n" +
                        "            }\n" +
                        "        }\n" +
                        "        return events;\n" +
                        "    }\n\n" +
                        "    @Override\n" +
                        "    public void close() {\n" +
                        "        consumer.close();\n" +
                        "    }\n" +
                        "}\n",
                schema.getNamespace(),
                schema.getName(),
                schema.getName(),
                schema.getTopic(),
                schema.getName(),
                schema.getName(),
                schema.getName(),
                schema.getName(),
                schema.getName()
        );
    }

    @Override
    public String getFileName(String schemaName) {
        return schemaName + ".java";
    }

    @Override
    public String getProducerFileName(String schemaName) {
        return schemaName + "Producer.java";
    }

    @Override
    public String getConsumerFileName(String schemaName) {
        return schemaName + "Consumer.java";
    }

    private String javaType(FieldType type) {
        switch (type) {
            case STRING:
                return "String";
            case INT:
                return "Integer";
            case LONG:
                return "Long";
            case FLOAT:
                return "Float";
            case DOUBLE:
                return "Double";
            case BOOLEAN:
                return "Boolean";
            case TIMESTAMP:
                return "Instant";
            case DECIMAL:
                return "java.math.BigDecimal";
            case ENUM:
                return "String"; // Simplified - could generate enum classes
            case ARRAY:
                return "List<Object>"; // Simplified - could use specific type
            case MAP:
                return "Map<String, Object>"; // Simplified - could use specific value type
            case RECORD:
                return "Object"; // Simplified - would need nested class
            default:
                return "Object";
        }
    }

    private String capitalize(String str) {
        if (str == null || str.isEmpty()) {
            return str;
        }
        return Character.toUpperCase(str.charAt(0)) + str.substring(1);
    }
}
