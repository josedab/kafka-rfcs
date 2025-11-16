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

import org.apache.kafka.common.Uuid;

import java.util.Objects;

/**
 * Represents a namespace in the Kafka cluster. A namespace provides isolation,
 * resource quotas, and security boundaries for multi-tenant deployments.
 */
public class Namespace {
    private final Uuid id;
    private final NamespaceSpec spec;
    private final NamespaceState state;

    public Namespace(Uuid id, NamespaceSpec spec, NamespaceState state) {
        this.id = Objects.requireNonNull(id, "id cannot be null");
        this.spec = Objects.requireNonNull(spec, "spec cannot be null");
        this.state = Objects.requireNonNull(state, "state cannot be null");
    }

    public Uuid getId() {
        return id;
    }

    public String getName() {
        return spec.getName();
    }

    public NamespaceSpec getSpec() {
        return spec;
    }

    public NamespaceState getState() {
        return state;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Namespace namespace = (Namespace) o;
        return Objects.equals(id, namespace.id) &&
               Objects.equals(spec, namespace.spec) &&
               Objects.equals(state, namespace.state);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, spec, state);
    }

    @Override
    public String toString() {
        return "Namespace{" +
               "id=" + id +
               ", spec=" + spec +
               ", state=" + state +
               '}';
    }

    public enum Status {
        CREATING,
        ACTIVE,
        UPDATING,
        DELETING,
        FAILED
    }
}
