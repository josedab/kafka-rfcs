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
package org.apache.kafka.metadata.namespace;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Specification for a Kafka namespace. A namespace defines resource quotas,
 * security policies, and isolation boundaries for multi-tenant deployments.
 */
public class NamespaceSpec {
    private final String name;
    private final String parent;
    private final List<String> children;
    private final ResourceSpec resources;
    private final SecuritySpec security;
    private final BillingSpec billing;

    public NamespaceSpec(
            String name,
            String parent,
            List<String> children,
            ResourceSpec resources,
            SecuritySpec security,
            BillingSpec billing) {
        this.name = Objects.requireNonNull(name, "name cannot be null");
        this.parent = parent != null ? parent : "root";
        this.children = children != null ? children : Collections.emptyList();
        this.resources = Objects.requireNonNull(resources, "resources cannot be null");
        this.security = Objects.requireNonNull(security, "security cannot be null");
        this.billing = billing != null ? billing : new BillingSpec("standard", null, Collections.emptyMap());
    }

    public String getName() {
        return name;
    }

    public String getParent() {
        return parent;
    }

    public List<String> getChildren() {
        return children;
    }

    public ResourceSpec getResources() {
        return resources;
    }

    public SecuritySpec getSecurity() {
        return security;
    }

    public BillingSpec getBilling() {
        return billing;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        NamespaceSpec that = (NamespaceSpec) o;
        return Objects.equals(name, that.name) &&
               Objects.equals(parent, that.parent) &&
               Objects.equals(children, that.children) &&
               Objects.equals(resources, that.resources) &&
               Objects.equals(security, that.security) &&
               Objects.equals(billing, that.billing);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, parent, children, resources, security, billing);
    }

    @Override
    public String toString() {
        return "NamespaceSpec{" +
               "name='" + name + '\'' +
               ", parent='" + parent + '\'' +
               ", children=" + children +
               ", resources=" + resources +
               ", security=" + security +
               ", billing=" + billing +
               '}';
    }
}
