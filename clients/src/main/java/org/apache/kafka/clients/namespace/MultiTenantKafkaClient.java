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
package org.apache.kafka.clients.namespace;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

/**
 * Multi-tenant aware Kafka client that automatically handles namespace prefixing
 * and configuration for isolated namespace environments.
 */
public class MultiTenantKafkaClient {
    public static final String NAMESPACE_HEADER = "X-Kafka-Namespace";
    public static final String NAMESPACE_CONFIG = "namespace";

    private final String namespace;
    private final Producer<String, byte[]> producer;
    private final Consumer<String, byte[]> consumer;

    /**
     * Creates a new multi-tenant Kafka client.
     *
     * @param namespace The namespace this client belongs to
     * @param baseProps Base Kafka client properties
     */
    public MultiTenantKafkaClient(String namespace, Properties baseProps) {
        if (namespace == null || namespace.trim().isEmpty()) {
            throw new IllegalArgumentException("Namespace cannot be null or empty");
        }

        this.namespace = namespace;

        // Configure producer
        Properties producerProps = new Properties(baseProps);
        configureNamespaceProperties(producerProps);
        producerProps.putIfAbsent(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.putIfAbsent(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        this.producer = new KafkaProducer<>(producerProps);

        // Configure consumer
        Properties consumerProps = new Properties(baseProps);
        configureNamespaceProperties(consumerProps);
        consumerProps.putIfAbsent(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.putIfAbsent(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        this.consumer = new KafkaConsumer<>(consumerProps);
    }

    /**
     * Configures properties specific to namespace isolation.
     *
     * @param props The properties to configure
     */
    private void configureNamespaceProperties(Properties props) {
        // Add namespace configuration
        props.put(NAMESPACE_CONFIG, namespace);

        // Set client ID with namespace prefix
        String clientIdSuffix = UUID.randomUUID().toString().substring(0, 8);
        props.putIfAbsent("client.id", namespace + "-" + clientIdSuffix);

        // Configure namespace-specific bootstrap servers if available
        String namespaceEndpoint = getNamespaceEndpoint(namespace);
        if (namespaceEndpoint != null) {
            props.put("bootstrap.servers", namespaceEndpoint);
        }

        // Configure SSL/TLS for namespace isolation
        String keystorePath = "/etc/kafka/namespaces/" + namespace + "/keystore.jks";
        String truststorePath = "/etc/kafka/namespaces/" + namespace + "/truststore.jks";

        // Only set if files exist (in a real implementation, we'd check file existence)
        props.putIfAbsent("ssl.keystore.location", keystorePath);
        props.putIfAbsent("ssl.truststore.location", truststorePath);
    }

    /**
     * Sends a message to a topic within this namespace.
     *
     * @param topic The topic name (will be automatically prefixed with namespace)
     * @param key The message key
     * @param value The message value
     * @return A Future for the record metadata
     */
    public Future<RecordMetadata> send(String topic, String key, byte[] value) {
        // Automatically prefix topic with namespace
        String namespacedTopic = getNamespacedTopic(topic);

        ProducerRecord<String, byte[]> record = new ProducerRecord<>(namespacedTopic, key, value);

        // Add namespace header for routing
        record.headers().add(NAMESPACE_HEADER, namespace.getBytes(StandardCharsets.UTF_8));

        return producer.send(record);
    }

    /**
     * Subscribes to topics within this namespace.
     *
     * @param topics The topic names (will be automatically prefixed with namespace)
     */
    public void subscribe(Collection<String> topics) {
        // Prefix all topics with namespace
        List<String> namespacedTopics = topics.stream()
            .map(this::getNamespacedTopic)
            .collect(Collectors.toList());

        consumer.subscribe(namespacedTopics);
    }

    /**
     * Gets the underlying producer instance.
     *
     * @return The Kafka producer
     */
    public Producer<String, byte[]> getProducer() {
        return producer;
    }

    /**
     * Gets the underlying consumer instance.
     *
     * @return The Kafka consumer
     */
    public Consumer<String, byte[]> getConsumer() {
        return consumer;
    }

    /**
     * Gets the namespace for this client.
     *
     * @return The namespace name
     */
    public String getNamespace() {
        return namespace;
    }

    /**
     * Closes the client and releases resources.
     */
    public void close() {
        producer.close();
        consumer.close();
    }

    /**
     * Converts a topic name to its namespaced version.
     *
     * @param topic The topic name
     * @return The namespaced topic name
     */
    private String getNamespacedTopic(String topic) {
        // Avoid double-prefixing
        if (topic.startsWith(namespace + ".")) {
            return topic;
        }
        return namespace + "." + topic;
    }

    /**
     * Gets the namespace-specific endpoint if configured.
     *
     * @param namespace The namespace name
     * @return The endpoint, or null if not configured
     */
    private String getNamespaceEndpoint(String namespace) {
        // In a real implementation, this would look up namespace-specific endpoints
        // from configuration or service discovery
        return null;
    }
}
