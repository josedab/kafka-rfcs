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
package org.apache.kafka.coordinator.transaction.crossdc;

import java.util.List;
import java.util.Objects;

/**
 * Represents a geographical region in a multi-datacenter deployment.
 */
public class Region {
    private final String name;
    private final List<String> endpoints;
    private final double weight;

    public Region(String name, List<String> endpoints, double weight) {
        this.name = name;
        this.endpoints = endpoints;
        this.weight = weight;
    }

    public String getName() {
        return name;
    }

    public List<String> getEndpoints() {
        return endpoints;
    }

    public double getWeight() {
        return weight;
    }

    public static Region fromName(String name) {
        // Simplified implementation - in production, would lookup from config
        return new Region(name, List.of(), 1.0);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Region region = (Region) o;
        return Objects.equals(name, region.name);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name);
    }

    @Override
    public String toString() {
        return "Region{name='" + name + "', endpoints=" + endpoints + ", weight=" + weight + "}";
    }
}
