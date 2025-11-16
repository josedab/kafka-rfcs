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

import org.apache.kafka.clients.producer.crossdc.GlobalTransactionManager.HybridTimestamp;

import java.util.UUID;

/**
 * Globally unique identifier for a cross-datacenter transaction.
 */
public class GlobalTransactionId {
    private final String transactionalId;
    private final HybridTimestamp timestamp;
    private final UUID uuid;

    public GlobalTransactionId(String transactionalId, HybridTimestamp timestamp, UUID uuid) {
        this.transactionalId = transactionalId;
        this.timestamp = timestamp;
        this.uuid = uuid;
    }

    public String getTransactionalId() {
        return transactionalId;
    }

    public HybridTimestamp getTimestamp() {
        return timestamp;
    }

    public UUID getUuid() {
        return uuid;
    }
}
