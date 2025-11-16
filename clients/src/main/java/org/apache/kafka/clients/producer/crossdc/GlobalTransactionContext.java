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

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Context for a global transaction in progress.
 */
public class GlobalTransactionContext {
    private final GlobalTransactionId id;
    private final Set<Region> participatingRegions;
    private final Map<Region, Integer> writeCount;

    public GlobalTransactionContext(GlobalTransactionId id, Set<Region> participatingRegions) {
        this.id = id;
        this.participatingRegions = participatingRegions;
        this.writeCount = new HashMap<>();
    }

    public GlobalTransactionId getId() {
        return id;
    }

    public Set<Region> getParticipatingRegions() {
        return participatingRegions;
    }

    public void addWrite(Region region, ProducerRecord<?, ?> record) {
        writeCount.merge(region, 1, Integer::sum);
    }

    public int getWriteCount(Region region) {
        return writeCount.getOrDefault(region, 0);
    }
}
