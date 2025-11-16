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
package org.apache.kafka.debugger.capture;

import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;

import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Asynchronous writer for time-series debug data
 */
public class TimeSeriesWriter {
    private final DebugStorageEngine storage;
    private final BlockingQueue<Object> writeQueue;
    private final ExecutorService executor;
    private volatile boolean running;

    public TimeSeriesWriter(Map<String, Object> config) {
        this.storage = new DebugStorageEngine(config);
        this.writeQueue = new LinkedBlockingQueue<>(10000);
        this.executor = Executors.newSingleThreadExecutor();
        this.running = true;

        // Start async writer thread
        executor.submit(this::writerLoop);
    }

    public void writeAsync(CapturedMessage message) {
        if (!writeQueue.offer(message)) {
            System.err.println("Debug write queue full, dropping message: " + message.getId());
        }
    }

    public void writeAsync(ConsumptionEvent event) {
        if (!writeQueue.offer(event)) {
            System.err.println("Debug write queue full, dropping consumption event");
        }
    }

    public void writeAckEvent(RecordMetadata metadata, Exception exception) {
        AckEvent event = new AckEvent(metadata, exception);
        if (!writeQueue.offer(event)) {
            System.err.println("Debug write queue full, dropping ack event");
        }
    }

    public void writeCommitEvent(Map<TopicPartition, OffsetAndMetadata> offsets) {
        CommitEvent event = new CommitEvent(offsets);
        if (!writeQueue.offer(event)) {
            System.err.println("Debug write queue full, dropping commit event");
        }
    }

    private void writerLoop() {
        while (running || !writeQueue.isEmpty()) {
            try {
                Object event = writeQueue.poll(100, TimeUnit.MILLISECONDS);
                if (event == null) continue;

                if (event instanceof CapturedMessage) {
                    storage.storeMessage((CapturedMessage) event);
                } else if (event instanceof ConsumptionEvent) {
                    storage.storeConsumptionEvent((ConsumptionEvent) event);
                } else if (event instanceof AckEvent) {
                    storage.storeAckEvent((AckEvent) event);
                } else if (event instanceof CommitEvent) {
                    storage.storeCommitEvent((CommitEvent) event);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("Error writing debug data: " + e.getMessage());
            }
        }
    }

    public void close() {
        running = false;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        storage.close();
    }

    private static class AckEvent {
        final RecordMetadata metadata;
        final Exception exception;

        AckEvent(RecordMetadata metadata, Exception exception) {
            this.metadata = metadata;
            this.exception = exception;
        }
    }

    private static class CommitEvent {
        final Map<TopicPartition, OffsetAndMetadata> offsets;

        CommitEvent(Map<TopicPartition, OffsetAndMetadata> offsets) {
            this.offsets = offsets;
        }
    }
}
