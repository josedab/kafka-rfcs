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
package org.apache.kafka.wasm.security;

/**
 * Capabilities that can be granted to WASM plugins
 */
public enum Capability {
    /**
     * Can send records to Kafka topics
     */
    PRODUCE("Can send records to Kafka topics"),

    /**
     * Can read records from Kafka topics
     */
    CONSUME("Can read records from Kafka topics"),

    /**
     * Can modify record contents
     */
    TRANSFORM("Can modify record contents"),

    /**
     * Can emit metrics
     */
    METRICS("Can emit metrics"),

    /**
     * Can write to logs
     */
    LOG("Can write to logs"),

    /**
     * Can make network calls
     */
    NETWORK("Can make network calls"),

    /**
     * Can read from filesystem
     */
    FILESYSTEM_READ("Can read from filesystem"),

    /**
     * Can write to filesystem
     */
    FILESYSTEM_WRITE("Can write to filesystem"),

    /**
     * Can allocate more than 10MB of memory
     */
    MEMORY_LARGE("Can allocate >10MB memory"),

    /**
     * Can use more than 100ms of CPU time
     */
    CPU_INTENSIVE("Can use >100ms CPU time");

    private final String description;

    Capability(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    /**
     * Parse capability from string
     *
     * @param name Capability name
     * @return Capability or null if not found
     */
    public static Capability fromString(String name) {
        try {
            return valueOf(name.toUpperCase());
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
