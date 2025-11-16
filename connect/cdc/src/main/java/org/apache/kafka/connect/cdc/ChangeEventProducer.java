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
package org.apache.kafka.connect.cdc;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Publishes change events to Kafka topics.
 */
public class ChangeEventProducer {
    private final KafkaProducer<Object, ChangeEvent> producer;
    private final String topicPrefix;

    public ChangeEventProducer(KafkaProducer<Object, ChangeEvent> producer, String topicPrefix) {
        this.producer = producer;
        this.topicPrefix = topicPrefix;
    }

    /**
     * Send a change event to the appropriate topic.
     */
    public void send(ChangeEvent event) {
        String topic = getTopic(event);
        ProducerRecord<Object, ChangeEvent> record = new ProducerRecord<>(
            topic,
            event.getKey(),
            event
        );
        producer.send(record);
    }

    /**
     * Begin a Kafka transaction.
     */
    public void beginTransaction() {
        producer.beginTransaction();
    }

    /**
     * Commit the current transaction.
     */
    public void commitTransaction() {
        producer.commitTransaction();
    }

    /**
     * Abort the current transaction.
     */
    public void abortTransaction() {
        producer.abortTransaction();
    }

    private String getTopic(ChangeEvent event) {
        return topicPrefix + "." + event.getDatabase() + "." + event.getTableName();
    }
}
