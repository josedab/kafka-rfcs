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

import org.apache.kafka.wasm.PluginDescriptor;

import java.util.Collections;
import java.util.EnumSet;
import java.util.Set;

/**
 * Security policy that defines what capabilities and resources a plugin can access
 */
public class SecurityPolicy {
    private final Set<Capability> allowedCapabilities;
    private final MemoryLimits memoryLimits;
    private final CpuLimits cpuLimits;
    private final NetworkPolicy networkPolicy;

    public SecurityPolicy(
            Set<Capability> allowedCapabilities,
            MemoryLimits memoryLimits,
            CpuLimits cpuLimits,
            NetworkPolicy networkPolicy) {
        this.allowedCapabilities = Collections.unmodifiableSet(allowedCapabilities);
        this.memoryLimits = memoryLimits;
        this.cpuLimits = cpuLimits;
        this.networkPolicy = networkPolicy;
    }

    /**
     * Create a default security policy with minimal permissions
     *
     * @return Default security policy
     */
    public static SecurityPolicy defaultPolicy() {
        Set<Capability> defaultCapabilities = EnumSet.of(
            Capability.LOG,
            Capability.TRANSFORM
        );

        return new SecurityPolicy(
            defaultCapabilities,
            new MemoryLimits(50 * 1024 * 1024), // 50MB
            new CpuLimits(100), // 100ms
            NetworkPolicy.deny()
        );
    }

    /**
     * Create a permissive security policy for trusted plugins
     *
     * @return Permissive security policy
     */
    public static SecurityPolicy permissivePolicy() {
        return new SecurityPolicy(
            EnumSet.allOf(Capability.class),
            new MemoryLimits(500 * 1024 * 1024), // 500MB
            new CpuLimits(5000), // 5 seconds
            NetworkPolicy.allowAll()
        );
    }

    /**
     * Create security policy from plugin descriptor
     *
     * @param descriptor Plugin descriptor
     * @return Security policy
     */
    public static SecurityPolicy fromDescriptor(PluginDescriptor descriptor) {
        Set<Capability> capabilities = EnumSet.noneOf(Capability.class);

        // Parse requested capabilities
        for (String capName : descriptor.getRequestedCapabilities()) {
            Capability cap = Capability.fromString(capName);
            if (cap != null) {
                capabilities.add(cap);
            }
        }

        // Validate against maximum allowed
        Set<Capability> maxAllowed = descriptor.getMaxAllowedCapabilities();
        if (!maxAllowed.isEmpty()) {
            capabilities.retainAll(maxAllowed);
        }

        return new SecurityPolicy(
            capabilities,
            new MemoryLimits(descriptor.getMaxMemoryMB() * 1024 * 1024),
            new CpuLimits(descriptor.getMaxCpuMillis()),
            NetworkPolicy.fromRules(descriptor.getNetworkRules())
        );
    }

    /**
     * Check if a capability is allowed
     *
     * @param capability Capability to check
     * @return true if allowed
     */
    public boolean hasCapability(Capability capability) {
        return allowedCapabilities.contains(capability);
    }

    /**
     * Get all allowed capabilities
     *
     * @return Set of allowed capabilities
     */
    public Set<Capability> getAllowedCapabilities() {
        return allowedCapabilities;
    }

    public MemoryLimits getMemoryLimits() {
        return memoryLimits;
    }

    public CpuLimits getCpuLimits() {
        return cpuLimits;
    }

    public NetworkPolicy getNetworkPolicy() {
        return networkPolicy;
    }

    /**
     * Memory limits for plugin execution
     */
    public static class MemoryLimits {
        private final long maxBytes;

        public MemoryLimits(long maxBytes) {
            this.maxBytes = maxBytes;
        }

        public long getMaxBytes() {
            return maxBytes;
        }

        public long getMaxMB() {
            return maxBytes / (1024 * 1024);
        }
    }

    /**
     * CPU limits for plugin execution
     */
    public static class CpuLimits {
        private final long maxMillis;
        private final long maxInstructions;

        public CpuLimits(long maxMillis) {
            this.maxMillis = maxMillis;
            // Rough estimate: 1 million instructions per millisecond
            this.maxInstructions = maxMillis * 1_000_000;
        }

        public long getMaxMillis() {
            return maxMillis;
        }

        public long getMaxInstructions() {
            return maxInstructions;
        }
    }

    /**
     * Network access policy
     */
    public static class NetworkPolicy {
        private final boolean allowAll;
        private final Set<String> allowedHosts;
        private final Set<Integer> allowedPorts;

        private NetworkPolicy(boolean allowAll, Set<String> allowedHosts, Set<Integer> allowedPorts) {
            this.allowAll = allowAll;
            this.allowedHosts = allowedHosts != null ? Collections.unmodifiableSet(allowedHosts) : Collections.emptySet();
            this.allowedPorts = allowedPorts != null ? Collections.unmodifiableSet(allowedPorts) : Collections.emptySet();
        }

        public static NetworkPolicy allowAll() {
            return new NetworkPolicy(true, null, null);
        }

        public static NetworkPolicy deny() {
            return new NetworkPolicy(false, Collections.emptySet(), Collections.emptySet());
        }

        public static NetworkPolicy fromRules(Set<String> rules) {
            // Simplified implementation
            // In real implementation, this would parse network rules
            return deny();
        }

        public boolean isAllowed(String host, int port) {
            if (allowAll) {
                return true;
            }
            return allowedHosts.contains(host) && allowedPorts.contains(port);
        }

        public boolean isAllowAll() {
            return allowAll;
        }

        public Set<String> getAllowedHosts() {
            return allowedHosts;
        }

        public Set<Integer> getAllowedPorts() {
            return allowedPorts;
        }
    }
}
