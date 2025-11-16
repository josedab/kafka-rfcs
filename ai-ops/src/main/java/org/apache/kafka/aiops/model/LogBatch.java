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
package org.apache.kafka.aiops.model;

import java.util.ArrayList;
import java.util.List;

/**
 * Represents a batch of log entries.
 */
public class LogBatch {
    private final List<String> entries;
    private final String source;

    public LogBatch() {
        this.entries = new ArrayList<>();
        this.source = "kafka";
    }

    public List<String> getEntries() {
        return entries;
    }

    public String getSource() {
        return source;
    }

    public void addEntry(String entry) {
        entries.add(entry);
    }
}
