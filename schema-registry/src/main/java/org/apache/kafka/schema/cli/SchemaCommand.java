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
package org.apache.kafka.schema.cli;

import joptsimple.OptionParser;
import joptsimple.OptionSet;
import joptsimple.OptionSpec;
import org.apache.kafka.schema.codegen.CodeGenerator;
import org.apache.kafka.schema.codegen.Language;
import org.apache.kafka.schema.evolution.CompatibilityResult;
import org.apache.kafka.schema.evolution.SchemaEvolutionEngine;
import org.apache.kafka.schema.model.Schema;
import org.apache.kafka.schema.model.SchemaMetadata;
import org.apache.kafka.schema.parser.SchemaDefinitionParser;
import org.apache.kafka.schema.registry.EmbeddedSchemaRegistry;
import org.apache.kafka.schema.registry.SchemaRegistrationResult;
import org.apache.kafka.schema.validator.SchemaValidator;
import org.apache.kafka.schema.validator.ValidationResult;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;

/**
 * Command-line interface for schema operations.
 *
 * Usage:
 *   kafka-schema generate --schema <file> --language <lang> --output <dir>
 *   kafka-schema register --schema <file>
 *   kafka-schema validate --schema <file>
 *   kafka-schema history --topic <topic>
 */
public class SchemaCommand {
    private static final SchemaDefinitionParser parser = new SchemaDefinitionParser();
    private static final CodeGenerator codeGenerator = new CodeGenerator();
    private static final EmbeddedSchemaRegistry registry = new EmbeddedSchemaRegistry();
    private static final SchemaValidator validator = new SchemaValidator();
    private static final SchemaEvolutionEngine evolutionEngine = new SchemaEvolutionEngine();

    public static void main(String[] args) {
        if (args.length == 0) {
            printUsage();
            System.exit(1);
        }

        String command = args[0];
        String[] commandArgs = Arrays.copyOfRange(args, 1, args.length);

        try {
            switch (command) {
                case "generate":
                    handleGenerate(commandArgs);
                    break;
                case "register":
                    handleRegister(commandArgs);
                    break;
                case "validate":
                    handleValidate(commandArgs);
                    break;
                case "history":
                    handleHistory(commandArgs);
                    break;
                case "list":
                    handleList();
                    break;
                case "help":
                case "--help":
                case "-h":
                    printUsage();
                    break;
                default:
                    System.err.println("Unknown command: " + command);
                    printUsage();
                    System.exit(1);
            }
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
            System.exit(1);
        }
    }

    private static void handleGenerate(String[] args) throws Exception {
        OptionParser parser = new OptionParser();
        OptionSpec<String> schemaOpt = parser.accepts("schema", "Schema definition file")
                .withRequiredArg().required();
        OptionSpec<String> languageOpt = parser.accepts("language", "Target language (java, python, go, typescript, rust)")
                .withRequiredArg().required();
        OptionSpec<String> outputOpt = parser.accepts("output", "Output directory")
                .withRequiredArg().required();

        OptionSet options = parser.parse(args);

        String schemaFile = options.valueOf(schemaOpt);
        String languageStr = options.valueOf(languageOpt);
        String outputDir = options.valueOf(outputOpt);

        Language language = Language.valueOf(languageStr.toUpperCase());
        List<Schema> schemas = SchemaCommand.parser.parseYaml(Paths.get(schemaFile));

        for (Schema schema : schemas) {
            System.out.println("Generating code for schema: " + schema.getName());
            Path outputPath = Paths.get(outputDir);
            codeGenerator.generateCode(schema, language, outputPath);
            System.out.println("Generated code in: " + outputPath);
        }
    }

    private static void handleRegister(String[] args) throws Exception {
        OptionParser parser = new OptionParser();
        OptionSpec<String> schemaOpt = parser.accepts("schema", "Schema definition file")
                .withRequiredArg().required();

        OptionSet options = parser.parse(args);
        String schemaFile = options.valueOf(schemaOpt);

        List<Schema> schemas = SchemaCommand.parser.parseYaml(Paths.get(schemaFile));

        for (Schema schema : schemas) {
            System.out.println("Registering schema: " + schema.getName());
            SchemaRegistrationResult result = registry.register(schema);

            if (result.isSuccess()) {
                System.out.println("Successfully registered with ID: " + result.getSchemaId());
            } else {
                System.err.println("Registration failed:");
                for (String error : result.getErrors()) {
                    System.err.println("  - " + error);
                }
            }
        }
    }

    private static void handleValidate(String[] args) throws Exception {
        OptionParser parser = new OptionParser();
        OptionSpec<String> schemaOpt = parser.accepts("schema", "Schema definition file")
                .withRequiredArg().required();
        OptionSpec<String> againstOpt = parser.accepts("against", "Compare against existing schema file")
                .withRequiredArg();

        OptionSet options = parser.parse(args);
        String schemaFile = options.valueOf(schemaOpt);

        List<Schema> schemas = SchemaCommand.parser.parseYaml(Paths.get(schemaFile));

        for (Schema schema : schemas) {
            System.out.println("Validating schema: " + schema.getName());
            ValidationResult result = validator.validate(schema);

            if (result.isValid()) {
                System.out.println("Schema is valid");

                // If comparing against another schema
                if (options.has(againstOpt)) {
                    String againstFile = options.valueOf(againstOpt);
                    List<Schema> againstSchemas = SchemaCommand.parser.parseYaml(Paths.get(againstFile));

                    for (Schema againstSchema : againstSchemas) {
                        if (againstSchema.getName().equals(schema.getName())) {
                            CompatibilityResult compat = evolutionEngine.checkCompatibility(
                                    againstSchema, schema);

                            if (compat.isCompatible()) {
                                System.out.println("Schema is compatible with existing version");
                            } else {
                                System.err.println("Schema is incompatible: " + compat.getReason());
                            }
                            break;
                        }
                    }
                }
            } else {
                System.err.println("Schema validation failed:");
                for (String error : result.getErrors()) {
                    System.err.println("  - " + error);
                }
            }
        }
    }

    private static void handleHistory(String[] args) throws Exception {
        OptionParser parser = new OptionParser();
        OptionSpec<String> topicOpt = parser.accepts("topic", "Topic name")
                .withRequiredArg().required();

        OptionSet options = parser.parse(args);
        String topic = options.valueOf(topicOpt);

        // This is simplified - in real implementation, would need to map topic to schema name
        System.out.println("Schema history for topic: " + topic);
        System.out.println("(History feature requires connection to Kafka cluster)");
    }

    private static void handleList() {
        System.out.println("Registered schemas:");
        List<String> schemaNames = registry.listSchemas();
        if (schemaNames.isEmpty()) {
            System.out.println("  (none)");
        } else {
            for (String name : schemaNames) {
                Schema schema = registry.getLatestSchema(name);
                if (schema != null) {
                    System.out.println("  - " + name + " (v" + schema.getVersion() + ")");
                }
            }
        }
    }

    private static void printUsage() {
        System.out.println("Kafka Schema-First Framework CLI");
        System.out.println();
        System.out.println("Usage: kafka-schema <command> [options]");
        System.out.println();
        System.out.println("Commands:");
        System.out.println("  generate   Generate type-safe client code from schema");
        System.out.println("  register   Register schema with the registry");
        System.out.println("  validate   Validate schema definition and compatibility");
        System.out.println("  history    Show schema evolution history for a topic");
        System.out.println("  list       List all registered schemas");
        System.out.println("  help       Show this help message");
        System.out.println();
        System.out.println("Examples:");
        System.out.println("  kafka-schema generate --schema kafka-schemas.yaml --language java --output ./generated");
        System.out.println("  kafka-schema register --schema kafka-schemas.yaml");
        System.out.println("  kafka-schema validate --schema new-schema.yaml --against current-schema.yaml");
        System.out.println("  kafka-schema history --topic user-events");
        System.out.println("  kafka-schema list");
    }
}
