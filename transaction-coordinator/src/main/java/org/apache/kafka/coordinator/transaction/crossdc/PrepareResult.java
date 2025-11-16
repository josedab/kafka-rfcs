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
 * Result of the prepare phase of a transaction.
 */
public class PrepareResult {
    private final boolean canCommit;
    private final WriteSet writeSet;
    private final String reason;

    private PrepareResult(boolean canCommit, WriteSet writeSet, String reason) {
        this.canCommit = canCommit;
        this.writeSet = writeSet;
        this.reason = reason;
    }

    public static PrepareResult success(WriteSet writeSet) {
        return new PrepareResult(true, writeSet, null);
    }

    public static PrepareResult failure(String reason) {
        return new PrepareResult(false, null, reason);
    }

    public boolean canCommit() {
        return canCommit;
    }

    public WriteSet getWriteSet() {
        return writeSet;
    }

    public String getReason() {
        return reason;
    }
}
