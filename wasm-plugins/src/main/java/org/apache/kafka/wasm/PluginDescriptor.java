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
package org.apache.kafka.wasm;

import org.apache.kafka.wasm.security.Capability;
import org.yaml.snakeyaml.Yaml;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Descriptor for a WASM plugin containing metadata and configuration
 */
public class PluginDescriptor {
    private final String id;
    private final String name;
    private final String version;
    private final String author;
    private final PluginType type;
    private final Map<String, String> configuration;
    private final List<String> requestedCapabilities;
    private final Set<Capability> maxAllowedCapabilities;
    private final long maxMemoryMB;
    private final long maxCpuMillis;
    private final Set<String> networkRules;
    private final String binaryUrl;
    private final String sha256;
    private final String sourcePath;
    private final boolean hotReloadEnabled;

    public enum PluginType {
        TRANSFORMER,
        SERIALIZER,
        DESERIALIZER,
        INTERCEPTOR,
        METRICS
    }

    private PluginDescriptor(Builder builder) {
        this.id = builder.id;
        this.name = builder.name;
        this.version = builder.version;
        this.author = builder.author;
        this.type = builder.type;
        this.configuration = Collections.unmodifiableMap(builder.configuration);
        this.requestedCapabilities = Collections.unmodifiableList(builder.requestedCapabilities);
        this.maxAllowedCapabilities = Collections.unmodifiableSet(builder.maxAllowedCapabilities);
        this.maxMemoryMB = builder.maxMemoryMB;
        this.maxCpuMillis = builder.maxCpuMillis;
        this.networkRules = Collections.unmodifiableSet(builder.networkRules);
        this.binaryUrl = builder.binaryUrl;
        this.sha256 = builder.sha256;
        this.sourcePath = builder.sourcePath;
        this.hotReloadEnabled = builder.hotReloadEnabled;
    }

    /**
     * Load plugin descriptor from YAML file
     *
     * @param yamlPath Path to YAML manifest
     * @return PluginDescriptor
     * @throws IOException if file cannot be read
     */
    @SuppressWarnings("unchecked")
    public static PluginDescriptor fromYaml(String yamlPath) throws IOException {
        Yaml yaml = new Yaml();
        try (InputStream input = new FileInputStream(yamlPath)) {
            Map<String, Object> data = yaml.load(input);

            Map<String, Object> metadata = (Map<String, Object>) data.get("metadata");
            Map<String, Object> spec = (Map<String, Object>) data.get("spec");
            Map<String, Object> resources = (Map<String, Object>) spec.getOrDefault("resources", new HashMap<>());
            List<Map<String, Object>> binaries = (List<Map<String, Object>>) spec.getOrDefault("binaries", Collections.emptyList());
            Map<String, Object> source = (Map<String, Object>) spec.getOrDefault("source", new HashMap<>());

            String binaryUrl = "";
            String sha256 = "";
            if (!binaries.isEmpty()) {
                Map<String, Object> binary = binaries.get(0);
                binaryUrl = (String) binary.getOrDefault("url", "");
                sha256 = (String) binary.getOrDefault("sha256", "");
            }

            Builder builder = new Builder()
                .setId(metadata.get("name") + "-" + metadata.get("version"))
                .setName((String) metadata.get("name"))
                .setVersion((String) metadata.get("version"))
                .setAuthor((String) metadata.getOrDefault("author", "Unknown"))
                .setType(PluginType.valueOf(((String) spec.get("type")).toUpperCase()))
                .setMaxMemoryMB(parseMemory((String) resources.getOrDefault("memory", "50MB")))
                .setMaxCpuMillis(parseCpuTime((String) resources.getOrDefault("cpu", "100ms")))
                .setBinaryUrl(binaryUrl)
                .setSha256(sha256)
                .setSourcePath((String) source.getOrDefault("path", ""));

            // Parse capabilities
            List<String> capabilities = (List<String>) spec.getOrDefault("capabilities", Collections.emptyList());
            for (String cap : capabilities) {
                builder.addRequestedCapability(cap);
            }

            return builder.build();
        }
    }

    private static long parseMemory(String memStr) {
        String upper = memStr.toUpperCase();
        if (upper.endsWith("MB")) {
            return Long.parseLong(upper.substring(0, upper.length() - 2));
        } else if (upper.endsWith("GB")) {
            return Long.parseLong(upper.substring(0, upper.length() - 2)) * 1024;
        }
        return Long.parseLong(memStr);
    }

    private static long parseCpuTime(String cpuStr) {
        String lower = cpuStr.toLowerCase();
        if (lower.endsWith("ms")) {
            return Long.parseLong(lower.substring(0, lower.length() - 2));
        } else if (lower.endsWith("s")) {
            return Long.parseLong(lower.substring(0, lower.length() - 1)) * 1000;
        }
        return Long.parseLong(cpuStr);
    }

    // Getters
    public String getId() {
        return id;
    }

    public String getName() {
        return name;
    }

    public String getVersion() {
        return version;
    }

    public String getAuthor() {
        return author;
    }

    public PluginType getType() {
        return type;
    }

    public Map<String, String> getConfiguration() {
        return configuration;
    }

    public List<String> getRequestedCapabilities() {
        return requestedCapabilities;
    }

    public Set<Capability> getMaxAllowedCapabilities() {
        return maxAllowedCapabilities;
    }

    public long getMaxMemoryMB() {
        return maxMemoryMB;
    }

    public long getMaxCpuMillis() {
        return maxCpuMillis;
    }

    public Set<String> getNetworkRules() {
        return networkRules;
    }

    public String getBinaryUrl() {
        return binaryUrl;
    }

    public String getSha256() {
        return sha256;
    }

    public String getSourcePath() {
        return sourcePath;
    }

    public boolean isHotReloadEnabled() {
        return hotReloadEnabled;
    }

    /**
     * Builder for PluginDescriptor
     */
    public static class Builder {
        private String id;
        private String name;
        private String version;
        private String author = "Unknown";
        private PluginType type = PluginType.TRANSFORMER;
        private Map<String, String> configuration = new HashMap<>();
        private List<String> requestedCapabilities = Collections.emptyList();
        private Set<Capability> maxAllowedCapabilities = EnumSet.allOf(Capability.class);
        private long maxMemoryMB = 50;
        private long maxCpuMillis = 100;
        private Set<String> networkRules = Collections.emptySet();
        private String binaryUrl = "";
        private String sha256 = "";
        private String sourcePath = "";
        private boolean hotReloadEnabled = false;

        public Builder setId(String id) {
            this.id = id;
            return this;
        }

        public Builder setName(String name) {
            this.name = name;
            return this;
        }

        public Builder setVersion(String version) {
            this.version = version;
            return this;
        }

        public Builder setAuthor(String author) {
            this.author = author;
            return this;
        }

        public Builder setType(PluginType type) {
            this.type = type;
            return this;
        }

        public Builder setConfiguration(Map<String, String> configuration) {
            this.configuration = new HashMap<>(configuration);
            return this;
        }

        public Builder addConfiguration(String key, String value) {
            this.configuration.put(key, value);
            return this;
        }

        public Builder setRequestedCapabilities(List<String> capabilities) {
            this.requestedCapabilities = capabilities;
            return this;
        }

        public Builder addRequestedCapability(String capability) {
            if (this.requestedCapabilities.isEmpty()) {
                this.requestedCapabilities = new java.util.ArrayList<>();
            }
            ((java.util.ArrayList<String>) this.requestedCapabilities).add(capability);
            return this;
        }

        public Builder setMaxAllowedCapabilities(Set<Capability> capabilities) {
            this.maxAllowedCapabilities = EnumSet.copyOf(capabilities);
            return this;
        }

        public Builder setMaxMemoryMB(long maxMemoryMB) {
            this.maxMemoryMB = maxMemoryMB;
            return this;
        }

        public Builder setMaxCpuMillis(long maxCpuMillis) {
            this.maxCpuMillis = maxCpuMillis;
            return this;
        }

        public Builder setNetworkRules(Set<String> networkRules) {
            this.networkRules = networkRules;
            return this;
        }

        public Builder setBinaryUrl(String binaryUrl) {
            this.binaryUrl = binaryUrl;
            return this;
        }

        public Builder setSha256(String sha256) {
            this.sha256 = sha256;
            return this;
        }

        public Builder setSourcePath(String sourcePath) {
            this.sourcePath = sourcePath;
            return this;
        }

        public Builder setHotReloadEnabled(boolean enabled) {
            this.hotReloadEnabled = enabled;
            return this;
        }

        public PluginDescriptor build() {
            if (id == null || id.isEmpty()) {
                throw new IllegalArgumentException("Plugin ID is required");
            }
            return new PluginDescriptor(this);
        }
    }
}
