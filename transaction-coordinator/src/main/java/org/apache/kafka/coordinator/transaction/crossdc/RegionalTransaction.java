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
import java.util.List;

/**
 * Represents a regional view of a global transaction.
 */
public class RegionalTransaction {
    private final GlobalTransactionId id;
    private final Region region;
    private volatile CrossDCTransactionState state;
    private final List<WriteSet.Write> writeSet;
    private final List<Read> readSet;

    public RegionalTransaction(GlobalTransactionId id, Region region) {
        this.id = id;
        this.region = region;
        this.state = CrossDCTransactionState.PREPARING;
        this.writeSet = new ArrayList<>();
        this.readSet = new ArrayList<>();
    }

    public GlobalTransactionId getId() {
        return id;
    }

    public Region getRegion() {
        return region;
    }

    public CrossDCTransactionState getState() {
        return state;
    }

    public void setState(CrossDCTransactionState state) {
        this.state = state;
    }

    public WriteSet getWriteSet() {
        return new WriteSet(writeSet);
    }

    public void addWrite(WriteSet.Write write) {
        writeSet.add(write);
    }

    public List<Read> getReadSet() {
        return new ArrayList<>(readSet);
    }

    public void addRead(Read read) {
        readSet.add(read);
    }

    /**
     * Represents a read operation in a transaction.
     */
    public static class Read {
        private final String key;
        private final HybridLogicalClock.HybridTimestamp readTimestamp;

        public Read(String key, HybridLogicalClock.HybridTimestamp readTimestamp) {
            this.key = key;
            this.readTimestamp = readTimestamp;
        }

        public String getKey() {
            return key;
        }

        public HybridLogicalClock.HybridTimestamp getReadTimestamp() {
            return readTimestamp;
        }
    }
}
