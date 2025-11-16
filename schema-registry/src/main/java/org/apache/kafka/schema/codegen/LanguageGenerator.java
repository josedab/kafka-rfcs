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

/**
 * Interface for language-specific code generators.
 */
public interface LanguageGenerator {
    /**
     * Generates a data class for the schema.
     */
    String generateDataClass(Schema schema);

    /**
     * Generates a producer class for the schema.
     */
    String generateProducer(Schema schema);

    /**
     * Generates a consumer class for the schema.
     */
    String generateConsumer(Schema schema);

    /**
     * Gets the file name for the data class.
     */
    String getFileName(String schemaName);

    /**
     * Gets the file name for the producer class.
     */
    String getProducerFileName(String schemaName);

    /**
     * Gets the file name for the consumer class.
     */
    String getConsumerFileName(String schemaName);
}
