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
package org.apache.kafka.controller.namespace;

import org.apache.kafka.common.Uuid;
import org.apache.kafka.metadata.namespace.Namespace;
import org.apache.kafka.metadata.namespace.NamespaceSpec;
import org.apache.kafka.metadata.namespace.NamespaceState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The NamespaceController manages the lifecycle of namespaces in the Kafka cluster.
 * It handles namespace creation, deletion, updates, and validation.
 */
public class NamespaceController {
    private static final Logger log = LoggerFactory.getLogger(NamespaceController.class);

    private final Map<String, Namespace> namespacesByName = new ConcurrentHashMap<>();
    private final Map<Uuid, Namespace> namespacesById = new ConcurrentHashMap<>();
    private final ResourceManager resourceManager;
    private final SecurityManager securityManager;
    private final IsolationEnforcer isolationEnforcer;

    public NamespaceController(
            ResourceManager resourceManager,
            SecurityManager securityManager,
            IsolationEnforcer isolationEnforcer) {
        this.resourceManager = resourceManager;
        this.securityManager = securityManager;
        this.isolationEnforcer = isolationEnforcer;
    }

    /**
     * Creates a new namespace with the given specification.
     *
     * @param spec The namespace specification
     * @return The result of the namespace creation operation
     */
    public CreateNamespaceResult createNamespace(NamespaceSpec spec) {
        log.info("Creating namespace: {}", spec.getName());

        // Validate namespace specification
        ValidationResult validation = validateSpec(spec);
        if (!validation.isValid()) {
            log.error("Namespace validation failed: {}", validation.getErrors());
            return CreateNamespaceResult.failure(validation.getErrors());
        }

        // Check if namespace already exists
        if (namespacesByName.containsKey(spec.getName())) {
            return CreateNamespaceResult.failure(
                Collections.singletonList("Namespace already exists: " + spec.getName())
            );
        }

        // Check resource availability
        ResourceAllocation allocation = resourceManager.allocate(spec.getResources());
        if (!allocation.isSuccessful()) {
            log.error("Failed to allocate resources for namespace: {}", spec.getName());
            return CreateNamespaceResult.failure(
                Collections.singletonList("Insufficient resources available")
            );
        }

        // Create isolation context
        IsolationContext isolation;
        try {
            isolation = isolationEnforcer.createIsolation(spec);
        } catch (Exception e) {
            log.error("Failed to create isolation for namespace: {}", spec.getName(), e);
            resourceManager.release(allocation.getAllocationId());
            return CreateNamespaceResult.failure(
                Collections.singletonList("Failed to create isolation: " + e.getMessage())
            );
        }

        // Configure security
        SecurityContext security;
        try {
            security = securityManager.configureNamespace(spec);
        } catch (Exception e) {
            log.error("Failed to configure security for namespace: {}", spec.getName(), e);
            isolationEnforcer.destroyIsolation(isolation.getIsolationId());
            resourceManager.release(allocation.getAllocationId());
            return CreateNamespaceResult.failure(
                Collections.singletonList("Failed to configure security: " + e.getMessage())
            );
        }

        // Create namespace
        Uuid namespaceId = Uuid.randomUuid();
        long now = System.currentTimeMillis();
        NamespaceState state = new NamespaceState(
            Namespace.Status.ACTIVE,
            allocation.getAllocationId(),
            isolation.getIsolationId(),
            security.getSecurityId(),
            now,
            now
        );

        Namespace namespace = new Namespace(namespaceId, spec, state);

        // Store namespace
        namespacesByName.put(spec.getName(), namespace);
        namespacesById.put(namespaceId, namespace);

        // Create default topics
        createDefaultTopics(namespace);

        log.info("Successfully created namespace: {} with ID: {}", spec.getName(), namespaceId);
        return CreateNamespaceResult.success(namespaceId);
    }

    /**
     * Deletes a namespace by name.
     *
     * @param name The name of the namespace to delete
     * @param cascade Whether to delete all resources in the namespace
     * @return The result of the deletion operation
     */
    public DeleteNamespaceResult deleteNamespace(String name, boolean cascade) {
        log.info("Deleting namespace: {} (cascade={})", name, cascade);

        Namespace namespace = namespacesByName.get(name);
        if (namespace == null) {
            return DeleteNamespaceResult.failure("Namespace not found: " + name);
        }

        // Remove from maps
        namespacesByName.remove(name);
        namespacesById.remove(namespace.getId());

        // Clean up resources
        NamespaceState state = namespace.getState();

        if (state.getIsolationId() != null) {
            isolationEnforcer.destroyIsolation(state.getIsolationId());
        }

        if (state.getSecurityId() != null) {
            securityManager.removeConfiguration(state.getSecurityId());
        }

        if (state.getAllocationId() != null) {
            resourceManager.release(state.getAllocationId());
        }

        log.info("Successfully deleted namespace: {}", name);
        return DeleteNamespaceResult.success();
    }

    /**
     * Retrieves a namespace by name.
     *
     * @param name The name of the namespace
     * @return The namespace, or null if not found
     */
    public Namespace getNamespace(String name) {
        return namespacesByName.get(name);
    }

    /**
     * Lists all namespaces in the cluster.
     *
     * @return A list of all namespaces
     */
    public List<Namespace> listNamespaces() {
        return new ArrayList<>(namespacesByName.values());
    }

    /**
     * Validates a namespace specification.
     *
     * @param spec The specification to validate
     * @return The validation result
     */
    private ValidationResult validateSpec(NamespaceSpec spec) {
        List<String> errors = new ArrayList<>();

        // Validate namespace name
        if (spec.getName() == null || spec.getName().trim().isEmpty()) {
            errors.add("Namespace name cannot be empty");
        } else if (!spec.getName().matches("^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")) {
            errors.add("Namespace name must consist of lowercase alphanumeric characters or '-'");
        }

        // Validate resource specifications
        if (spec.getResources() == null) {
            errors.add("Resource specification is required");
        }

        // Validate security specifications
        if (spec.getSecurity() == null) {
            errors.add("Security specification is required");
        }

        return new ValidationResult(errors.isEmpty(), errors);
    }

    /**
     * Creates default internal topics for a namespace.
     *
     * @param namespace The namespace for which to create default topics
     */
    private void createDefaultTopics(Namespace namespace) {
        String prefix = namespace.getName() + ".";

        log.debug("Creating default topics for namespace: {}", namespace.getName());

        // These would integrate with the existing topic creation logic
        // For now, we just log the intent
        log.debug("Would create topic: {}", prefix + "__consumer_offsets");
        log.debug("Would create topic: {}", prefix + "__transaction_state");
        log.debug("Would create topic: {}", prefix + "__schema_registry");
        log.debug("Would create topic: {}", prefix + "__audit_log");
    }

    /**
     * Result of a namespace creation operation.
     */
    public static class CreateNamespaceResult {
        private final boolean success;
        private final Uuid namespaceId;
        private final List<String> errors;

        private CreateNamespaceResult(boolean success, Uuid namespaceId, List<String> errors) {
            this.success = success;
            this.namespaceId = namespaceId;
            this.errors = errors;
        }

        public static CreateNamespaceResult success(Uuid namespaceId) {
            return new CreateNamespaceResult(true, namespaceId, Collections.emptyList());
        }

        public static CreateNamespaceResult failure(List<String> errors) {
            return new CreateNamespaceResult(false, null, errors);
        }

        public boolean isSuccess() { return success; }
        public Uuid getNamespaceId() { return namespaceId; }
        public List<String> getErrors() { return errors; }
    }

    /**
     * Result of a namespace deletion operation.
     */
    public static class DeleteNamespaceResult {
        private final boolean success;
        private final String error;

        private DeleteNamespaceResult(boolean success, String error) {
            this.success = success;
            this.error = error;
        }

        public static DeleteNamespaceResult success() {
            return new DeleteNamespaceResult(true, null);
        }

        public static DeleteNamespaceResult failure(String error) {
            return new DeleteNamespaceResult(false, error);
        }

        public boolean isSuccess() { return success; }
        public String getError() { return error; }
    }

    /**
     * Result of a validation operation.
     */
    private static class ValidationResult {
        private final boolean valid;
        private final List<String> errors;

        ValidationResult(boolean valid, List<String> errors) {
            this.valid = valid;
            this.errors = errors;
        }

        boolean isValid() { return valid; }
        List<String> getErrors() { return errors; }
    }
}
