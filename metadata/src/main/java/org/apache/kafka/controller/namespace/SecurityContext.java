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

import org.apache.kafka.metadata.namespace.SecuritySpec;

/**
 * Represents a security context for a namespace including certificates,
 * keys, and authentication configuration.
 */
public class SecurityContext {
    private final String securityId;
    private final String namespaceName;
    private final SecuritySpec spec;

    public SecurityContext(String securityId, String namespaceName, SecuritySpec spec) {
        this.securityId = securityId;
        this.namespaceName = namespaceName;
        this.spec = spec;
    }

    public String getSecurityId() {
        return securityId;
    }

    public String getNamespaceName() {
        return namespaceName;
    }

    public SecuritySpec getSpec() {
        return spec;
    }
}
