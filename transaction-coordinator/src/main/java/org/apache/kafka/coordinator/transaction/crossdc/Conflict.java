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

/**
 * Base class for transaction conflicts.
 */
public abstract class Conflict {
    private final GlobalTransactionId txId1;
    private final GlobalTransactionId txId2;
    private final String key;

    protected Conflict(GlobalTransactionId txId1, GlobalTransactionId txId2, String key) {
        this.txId1 = txId1;
        this.txId2 = txId2;
        this.key = key;
    }

    public GlobalTransactionId getTxId1() {
        return txId1;
    }

    public GlobalTransactionId getTxId2() {
        return txId2;
    }

    public String getKey() {
        return key;
    }

    /**
     * Write-write conflict between two transactions.
     */
    public static class WriteWriteConflict extends Conflict {
        public WriteWriteConflict(GlobalTransactionId txId1, GlobalTransactionId txId2, String key) {
            super(txId1, txId2, key);
        }

        @Override
        public String toString() {
            return "WriteWriteConflict{txId1=" + getTxId1() + ", txId2=" + getTxId2() + ", key='" + getKey() + "'}";
        }
    }

    /**
     * Read-write conflict between two transactions.
     */
    public static class ReadWriteConflict extends Conflict {
        public ReadWriteConflict(GlobalTransactionId txId1, GlobalTransactionId txId2, String key) {
            super(txId1, txId2, key);
        }

        @Override
        public String toString() {
            return "ReadWriteConflict{txId1=" + getTxId1() + ", txId2=" + getTxId2() + ", key='" + getKey() + "'}";
        }
    }
}
