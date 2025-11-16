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
package org.apache.kafka.debugger.state;

import java.util.List;
import java.util.Map;

/**
 * Statistics about state store
 */
public class StateStatistics {
    private final int entryCount;
    private final long totalSize;
    private final List<String> hotKeys;
    private final Map<String, Integer> accessPatterns;

    public StateStatistics(int entryCount, long totalSize, List<String> hotKeys,
                          Map<String, Integer> accessPatterns) {
        this.entryCount = entryCount;
        this.totalSize = totalSize;
        this.hotKeys = hotKeys;
        this.accessPatterns = accessPatterns;
    }

    public int getEntryCount() {
        return entryCount;
    }

    public long getTotalSize() {
        return totalSize;
    }

    public List<String> getHotKeys() {
        return hotKeys;
    }

    public Map<String, Integer> getAccessPatterns() {
        return accessPatterns;
    }
}
