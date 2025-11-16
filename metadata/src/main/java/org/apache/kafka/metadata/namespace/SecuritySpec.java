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
 * Security specifications for a namespace including isolation level,
 * encryption settings, authentication methods, and network policies.
 */
public class SecuritySpec {
    private final IsolationLevel isolation;
    private final EncryptionConfig encryption;
    private final List<AuthenticationMethod> authentication;
    private final NetworkPolicies networkPolicies;

    public SecuritySpec(
            IsolationLevel isolation,
            EncryptionConfig encryption,
            List<AuthenticationMethod> authentication,
            NetworkPolicies networkPolicies) {
        this.isolation = isolation != null ? isolation : IsolationLevel.STANDARD;
        this.encryption = Objects.requireNonNull(encryption, "encryption cannot be null");
        this.authentication = authentication != null ? authentication : Collections.emptyList();
        this.networkPolicies = networkPolicies != null ? networkPolicies : new NetworkPolicies(Collections.emptyList(), Collections.emptyList());
    }

    public IsolationLevel getIsolation() {
        return isolation;
    }

    public EncryptionConfig getEncryption() {
        return encryption;
    }

    public List<AuthenticationMethod> getAuthentication() {
        return authentication;
    }

    public NetworkPolicies getNetworkPolicies() {
        return networkPolicies;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SecuritySpec that = (SecuritySpec) o;
        return isolation == that.isolation &&
               Objects.equals(encryption, that.encryption) &&
               Objects.equals(authentication, that.authentication) &&
               Objects.equals(networkPolicies, that.networkPolicies);
    }

    @Override
    public int hashCode() {
        return Objects.hash(isolation, encryption, authentication, networkPolicies);
    }

    @Override
    public String toString() {
        return "SecuritySpec{" +
               "isolation=" + isolation +
               ", encryption=" + encryption +
               ", authentication=" + authentication +
               ", networkPolicies=" + networkPolicies +
               '}';
    }

    public enum IsolationLevel {
        STRICT,
        STANDARD,
        RELAXED
    }

    public static class EncryptionConfig {
        private final boolean atRest;
        private final boolean inTransit;
        private final String algorithm;

        public EncryptionConfig(boolean atRest, boolean inTransit, String algorithm) {
            this.atRest = atRest;
            this.inTransit = inTransit;
            this.algorithm = algorithm != null ? algorithm : "AES-256-GCM";
        }

        public boolean isAtRest() { return atRest; }
        public boolean isInTransit() { return inTransit; }
        public String getAlgorithm() { return algorithm; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            EncryptionConfig that = (EncryptionConfig) o;
            return atRest == that.atRest &&
                   inTransit == that.inTransit &&
                   Objects.equals(algorithm, that.algorithm);
        }

        @Override
        public int hashCode() {
            return Objects.hash(atRest, inTransit, algorithm);
        }

        @Override
        public String toString() {
            return "EncryptionConfig{" +
                   "atRest=" + atRest +
                   ", inTransit=" + inTransit +
                   ", algorithm='" + algorithm + '\'' +
                   '}';
        }
    }

    public static class AuthenticationMethod {
        private final String method;
        private final boolean required;
        private final String issuer;

        public AuthenticationMethod(String method, boolean required, String issuer) {
            this.method = Objects.requireNonNull(method, "method cannot be null");
            this.required = required;
            this.issuer = issuer;
        }

        public String getMethod() { return method; }
        public boolean isRequired() { return required; }
        public String getIssuer() { return issuer; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            AuthenticationMethod that = (AuthenticationMethod) o;
            return required == that.required &&
                   Objects.equals(method, that.method) &&
                   Objects.equals(issuer, that.issuer);
        }

        @Override
        public int hashCode() {
            return Objects.hash(method, required, issuer);
        }

        @Override
        public String toString() {
            return "AuthenticationMethod{" +
                   "method='" + method + '\'' +
                   ", required=" + required +
                   ", issuer='" + issuer + '\'' +
                   '}';
        }
    }

    public static class NetworkPolicies {
        private final List<NetworkPolicy> ingress;
        private final List<NetworkPolicy> egress;

        public NetworkPolicies(List<NetworkPolicy> ingress, List<NetworkPolicy> egress) {
            this.ingress = ingress != null ? ingress : Collections.emptyList();
            this.egress = egress != null ? egress : Collections.emptyList();
        }

        public List<NetworkPolicy> getIngress() { return ingress; }
        public List<NetworkPolicy> getEgress() { return egress; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            NetworkPolicies that = (NetworkPolicies) o;
            return Objects.equals(ingress, that.ingress) &&
                   Objects.equals(egress, that.egress);
        }

        @Override
        public int hashCode() {
            return Objects.hash(ingress, egress);
        }

        @Override
        public String toString() {
            return "NetworkPolicies{" +
                   "ingress=" + ingress +
                   ", egress=" + egress +
                   '}';
        }
    }

    public static class NetworkPolicy {
        private final String from;
        private final List<Integer> ports;

        public NetworkPolicy(String from, List<Integer> ports) {
            this.from = from;
            this.ports = ports != null ? ports : Collections.emptyList();
        }

        public String getFrom() { return from; }
        public List<Integer> getPorts() { return ports; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            NetworkPolicy that = (NetworkPolicy) o;
            return Objects.equals(from, that.from) &&
                   Objects.equals(ports, that.ports);
        }

        @Override
        public int hashCode() {
            return Objects.hash(from, ports);
        }

        @Override
        public String toString() {
            return "NetworkPolicy{" +
                   "from='" + from + '\'' +
                   ", ports=" + ports +
                   '}';
        }
    }
}
