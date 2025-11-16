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

/**
 * Represents an isolation context for a namespace including cgroup paths,
 * network namespaces, and other isolation primitives.
 */
public class IsolationContext {
    private final String isolationId;
    private final String namespaceName;
    private final String cgroupPath;
    private final String netNamespace;

    public IsolationContext(
            String isolationId,
            String namespaceName,
            String cgroupPath,
            String netNamespace) {
        this.isolationId = isolationId;
        this.namespaceName = namespaceName;
        this.cgroupPath = cgroupPath;
        this.netNamespace = netNamespace;
    }

    public String getIsolationId() {
        return isolationId;
    }

    public String getNamespaceName() {
        return namespaceName;
    }

    public String getCgroupPath() {
        return cgroupPath;
    }

    public String getNetNamespace() {
        return netNamespace;
    }
}
