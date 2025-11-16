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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

/**
 * Represents the set of writes performed by a transaction.
 */
public class WriteSet {
    private final List<Write> writes;

    public WriteSet() {
        this.writes = new ArrayList<>();
    }

    public WriteSet(Collection<Write> writes) {
        this.writes = new ArrayList<>(writes);
    }

    public void addWrite(Write write) {
        writes.add(write);
    }

    public List<Write> getWrites() {
        return Collections.unmodifiableList(writes);
    }

    public boolean isEmpty() {
        return writes.isEmpty();
    }

    public int size() {
        return writes.size();
    }

    /**
     * Represents a single write operation.
     */
    public static class Write {
        private final String key;
        private final byte[] value;
        private final String topic;
        private final int partition;

        public Write(String key, byte[] value, String topic, int partition) {
            this.key = key;
            this.value = value;
            this.topic = topic;
            this.partition = partition;
        }

        public String getKey() {
            return key;
        }

        public byte[] getValue() {
            return value;
        }

        public String getTopic() {
            return topic;
        }

        public int getPartition() {
            return partition;
        }
    }
}
