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

import org.apache.kafka.metadata.namespace.BillingSpec;
import org.apache.kafka.metadata.namespace.Namespace;
import org.apache.kafka.metadata.namespace.NamespaceSpec;
import org.apache.kafka.metadata.namespace.ResourceSpec;
import org.apache.kafka.metadata.namespace.SecuritySpec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for the NamespaceController.
 */
public class NamespaceControllerTest {
    private NamespaceController controller;

    @BeforeEach
    public void setup() {
        ResourceManager resourceManager = new ResourceManager();
        SecurityManager securityManager = new SecurityManager();
        IsolationEnforcer isolationEnforcer = new IsolationEnforcer();

        controller = new NamespaceController(
            resourceManager,
            securityManager,
            isolationEnforcer
        );
    }

    @Test
    public void testCreateNamespace() {
        NamespaceSpec spec = createTestNamespaceSpec("test-namespace");

        NamespaceController.CreateNamespaceResult result = controller.createNamespace(spec);

        assertTrue(result.isSuccess(), "Namespace creation should succeed");
        assertNotNull(result.getNamespaceId(), "Namespace ID should not be null");
        assertTrue(result.getErrors().isEmpty(), "Should have no errors");
    }

    @Test
    public void testCreateDuplicateNamespace() {
        NamespaceSpec spec = createTestNamespaceSpec("duplicate-namespace");

        NamespaceController.CreateNamespaceResult result1 = controller.createNamespace(spec);
        assertTrue(result1.isSuccess(), "First creation should succeed");

        NamespaceController.CreateNamespaceResult result2 = controller.createNamespace(spec);
        assertFalse(result2.isSuccess(), "Duplicate creation should fail");
        assertFalse(result2.getErrors().isEmpty(), "Should have errors");
    }

    @Test
    public void testGetNamespace() {
        NamespaceSpec spec = createTestNamespaceSpec("get-test-namespace");

        controller.createNamespace(spec);

        Namespace namespace = controller.getNamespace("get-test-namespace");
        assertNotNull(namespace, "Should find the namespace");
        assertEquals("get-test-namespace", namespace.getName());
    }

    @Test
    public void testListNamespaces() {
        NamespaceSpec spec1 = createTestNamespaceSpec("namespace-1");
        NamespaceSpec spec2 = createTestNamespaceSpec("namespace-2");

        controller.createNamespace(spec1);
        controller.createNamespace(spec2);

        List<Namespace> namespaces = controller.listNamespaces();
        assertEquals(2, namespaces.size(), "Should have 2 namespaces");
    }

    @Test
    public void testDeleteNamespace() {
        NamespaceSpec spec = createTestNamespaceSpec("delete-test-namespace");

        controller.createNamespace(spec);

        NamespaceController.DeleteNamespaceResult result =
            controller.deleteNamespace("delete-test-namespace", false);

        assertTrue(result.isSuccess(), "Deletion should succeed");

        Namespace namespace = controller.getNamespace("delete-test-namespace");
        assertNull(namespace, "Namespace should be deleted");
    }

    @Test
    public void testDeleteNonExistentNamespace() {
        NamespaceController.DeleteNamespaceResult result =
            controller.deleteNamespace("non-existent", false);

        assertFalse(result.isSuccess(), "Deletion should fail");
        assertNotNull(result.getError(), "Should have error message");
    }

    @Test
    public void testValidateNamespaceSpec() {
        // Test with invalid name
        NamespaceSpec invalidSpec = new NamespaceSpec(
            "Invalid_Name",  // Uppercase and underscore are not allowed
            "root",
            Collections.emptyList(),
            createTestResourceSpec(),
            createTestSecuritySpec(),
            createTestBillingSpec()
        );

        NamespaceController.CreateNamespaceResult result =
            controller.createNamespace(invalidSpec);

        assertFalse(result.isSuccess(), "Should fail validation");
        assertFalse(result.getErrors().isEmpty(), "Should have validation errors");
    }

    private NamespaceSpec createTestNamespaceSpec(String name) {
        return new NamespaceSpec(
            name,
            "root",
            Collections.emptyList(),
            createTestResourceSpec(),
            createTestSecuritySpec(),
            createTestBillingSpec()
        );
    }

    private ResourceSpec createTestResourceSpec() {
        ResourceSpec.ResourceLimits limits = new ResourceSpec.ResourceLimits(
            "10",      // cpu
            "100Gi",   // memory
            "1Ti",     // storage
            "1Gbps",   // bandwidth
            1000,      // partitions
            5000       // connections
        );

        ResourceSpec.ResourceGuaranteed guaranteed = new ResourceSpec.ResourceGuaranteed(
            "2",       // cpu
            "20Gi",    // memory
            "200Gi",   // storage
            "200Mbps"  // bandwidth
        );

        ResourceSpec.BurstableConfig burstable = new ResourceSpec.BurstableConfig(
            true,
            2.0
        );

        return new ResourceSpec(limits, guaranteed, burstable);
    }

    private SecuritySpec createTestSecuritySpec() {
        SecuritySpec.EncryptionConfig encryption = new SecuritySpec.EncryptionConfig(
            true,
            true,
            "AES-256-GCM"
        );

        return new SecuritySpec(
            SecuritySpec.IsolationLevel.STANDARD,
            encryption,
            Collections.emptyList(),
            null
        );
    }

    private BillingSpec createTestBillingSpec() {
        return new BillingSpec(
            "standard",
            "engineering",
            Collections.singletonMap("environment", "test")
        );
    }
}
