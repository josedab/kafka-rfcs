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

import org.apache.kafka.schema.model.Schema;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

/**
 * Main code generation engine for creating type-safe client code from schemas.
 */
public class CodeGenerator {
    private final Map<Language, LanguageGenerator> generators = new HashMap<>();

    public CodeGenerator() {
        // Register available generators
        generators.put(Language.JAVA, new JavaGenerator());
        // Future: add Python, Go, TypeScript, Rust generators
    }

    /**
     * Generates code for a schema in the specified language.
     *
     * @param schema the schema to generate code from
     * @param language the target programming language
     * @param outputDir the output directory
     * @throws IOException if file operations fail
     */
    public void generateCode(Schema schema, Language language, Path outputDir) throws IOException {
        LanguageGenerator generator = generators.get(language);
        if (generator == null) {
            throw new IllegalArgumentException("Unsupported language: " + language);
        }

        // Create output directory if it doesn't exist
        Files.createDirectories(outputDir);

        // Generate data class
        String dataClass = generator.generateDataClass(schema);
        Path dataClassPath = outputDir.resolve(generator.getFileName(schema.getName()));
        Files.write(dataClassPath, dataClass.getBytes());

        // Generate producer
        String producer = generator.generateProducer(schema);
        Path producerPath = outputDir.resolve(generator.getProducerFileName(schema.getName()));
        Files.write(producerPath, producer.getBytes());

        // Generate consumer
        String consumer = generator.generateConsumer(schema);
        Path consumerPath = outputDir.resolve(generator.getConsumerFileName(schema.getName()));
        Files.write(consumerPath, consumer.getBytes());
    }

    /**
     * Generates code for a schema in the specified language (convenience method).
     *
     * @param schema the schema to generate code from
     * @param language the target programming language
     * @param outputDirPath the output directory path as string
     * @throws IOException if file operations fail
     */
    public void generateCode(Schema schema, Language language, String outputDirPath) throws IOException {
        generateCode(schema, language, Paths.get(outputDirPath));
    }

    /**
     * Checks if a language is supported.
     *
     * @param language the language to check
     * @return true if supported
     */
    public boolean isLanguageSupported(Language language) {
        return generators.containsKey(language);
    }
}
