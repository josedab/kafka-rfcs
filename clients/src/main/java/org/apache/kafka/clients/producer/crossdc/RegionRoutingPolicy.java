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
package org.apache.kafka.clients.producer.crossdc;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.crossdc.GlobalTransactionManager.Region;

import java.util.Map;
import java.util.Properties;

/**
 * Policy for routing records to regions.
 */
public class RegionRoutingPolicy {
    private final String defaultRegion;

    public RegionRoutingPolicy(Properties properties) {
        this.defaultRegion = properties.getProperty("default.region", "us-east");
    }

    public RegionRoutingPolicy(Map<String, Object> configs) {
        this.defaultRegion = (String) configs.getOrDefault("default.region", "us-east");
    }

    /**
     * Select the target region for a record.
     *
     * @param record The producer record
     * @return The target region
     */
    public Region selectRegion(ProducerRecord<?, ?> record) {
        // Simple implementation - in production, would use topic configuration,
        // partition mapping, or custom routing logic
        return Region.fromName(defaultRegion);
    }
}
