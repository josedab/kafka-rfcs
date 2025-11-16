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
package org.apache.kafka.connect.cdc.snapshot;

/**
 * Represents a snapshot event for a row.
 */
public class SnapshotEvent {
    private final String table;
    private final SnapshotManager.Row row;
    private final SnapshotManager.SnapshotType type;

    public SnapshotEvent(String table, SnapshotManager.Row row, SnapshotManager.SnapshotType type) {
        this.table = table;
        this.row = row;
        this.type = type;
    }

    public String getTable() {
        return table;
    }

    public SnapshotManager.Row getRow() {
        return row;
    }

    public SnapshotManager.SnapshotType getType() {
        return type;
    }
}
