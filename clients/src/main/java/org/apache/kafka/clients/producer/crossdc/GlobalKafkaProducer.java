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

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

/**
 * Kafka producer with support for global cross-datacenter transactions.
 * Extends KafkaProducer to add multi-region transaction capabilities.
 *
 * @param <K> The key type
 * @param <V> The value type
 */
public class GlobalKafkaProducer<K, V> extends KafkaProducer<K, V> {
    private final GlobalTransactionManager txManager;
    private final RegionRoutingPolicy routingPolicy;
    private GlobalTransactionContext currentTx;
    private final String transactionalId;

    public GlobalKafkaProducer(Properties properties) {
        super(properties);
        this.transactionalId = properties.getProperty("transactional.id");
        this.txManager = new GlobalTransactionManager(properties);
        this.routingPolicy = new RegionRoutingPolicy(properties);
    }

    public GlobalKafkaProducer(Map<String, Object> configs) {
        super(configs);
        this.transactionalId = (String) configs.get("transactional.id");
        this.txManager = new GlobalTransactionManager(configs);
        this.routingPolicy = new RegionRoutingPolicy(configs);
    }

    /**
     * Begin a global transaction spanning multiple regions.
     *
     * @param regions The regions participating in this transaction
     * @throws IllegalStateException if a transaction is already in progress
     */
    public void beginGlobalTransaction(Set<String> regions) {
        if (currentTx != null) {
            throw new IllegalStateException("Transaction already in progress");
        }

        // Convert region names to Region objects
        Set<Region> regionSet = regions.stream()
            .map(Region::fromName)
            .collect(Collectors.toSet());

        // Begin global transaction
        GlobalTransactionId gtxId = txManager.beginTransaction(
            transactionalId,
            regionSet
        );

        currentTx = new GlobalTransactionContext(gtxId, regionSet);
    }

    /**
     * Send a record as part of a global transaction.
     *
     * @param record The record to send
     * @return Future containing record metadata
     */
    @Override
    public Future<RecordMetadata> send(ProducerRecord<K, V> record) {
        if (currentTx == null) {
            // Non-transactional send
            return super.send(record);
        }

        // Determine target region
        Region targetRegion = routingPolicy.selectRegion(record);

        // Add to transaction
        currentTx.addWrite(targetRegion, record);

        // Send with transaction context
        ProducerRecord<K, V> txRecord = addTransactionHeaders(record, currentTx);

        return super.send(txRecord);
    }

    /**
     * Commit the global transaction.
     *
     * @throws TransactionAbortedException if the transaction was aborted
     * @throws IllegalStateException if no transaction is in progress
     */
    public void commitGlobalTransaction() {
        if (currentTx == null) {
            throw new IllegalStateException("No transaction in progress");
        }

        try {
            // Commit globally
            CommitResult result = txManager.commitTransaction(currentTx.getId());

            if (!result.isSuccess()) {
                throw new TransactionAbortedException(result.getReason());
            }

            // Flush to ensure all messages are sent
            flush();

        } finally {
            currentTx = null;
        }
    }

    /**
     * Abort the global transaction.
     *
     * @throws IllegalStateException if no transaction is in progress
     */
    public void abortGlobalTransaction() {
        if (currentTx == null) {
            throw new IllegalStateException("No transaction in progress");
        }

        try {
            txManager.abortTransaction(currentTx.getId());
        } finally {
            currentTx = null;
        }
    }

    /**
     * Add transaction headers to a producer record.
     */
    private ProducerRecord<K, V> addTransactionHeaders(
        ProducerRecord<K, V> record,
        GlobalTransactionContext ctx
    ) {
        Headers headers = record.headers();

        // Add global transaction ID
        headers.add(new RecordHeader(
            "gtx.id",
            ctx.getId().getUuid().toString().getBytes(StandardCharsets.UTF_8)
        ));

        // Add transaction timestamp
        headers.add(new RecordHeader(
            "gtx.timestamp",
            Long.toString(ctx.getId().getTimestamp().getPhysical()).getBytes(StandardCharsets.UTF_8)
        ));

        return new ProducerRecord<>(
            record.topic(),
            record.partition(),
            record.timestamp(),
            record.key(),
            record.value(),
            headers
        );
    }

    /**
     * Region class (simplified reference).
     */
    private static class Region {
        private final String name;

        private Region(String name) {
            this.name = name;
        }

        public static Region fromName(String name) {
            return new Region(name);
        }

        public String getName() {
            return name;
        }
    }

    /**
     * Exception thrown when a transaction is aborted.
     */
    public static class TransactionAbortedException extends RuntimeException {
        public TransactionAbortedException(String message) {
            super(message);
        }
    }
}
