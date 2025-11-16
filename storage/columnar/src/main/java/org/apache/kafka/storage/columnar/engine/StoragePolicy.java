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
package org.apache.kafka.storage.columnar.engine;

import org.apache.kafka.common.TopicPartition;

/**
 * Policy for determining when to convert data to columnar format
 */
public class StoragePolicy {
    private final long minMessages;
    private final long delayMs;

    public StoragePolicy(long minMessages, long delayMs) {
        this.minMessages = minMessages;
        this.delayMs = delayMs;
    }

    /**
     * Determine if a partition should be converted to columnar format
     * based on the policy criteria
     */
    public boolean shouldConvertToColumnar(TopicPartition tp) {
        // TODO: Implement logic based on message count, age, and access patterns
        return true;
    }

    public long getMinMessages() {
        return minMessages;
    }

    public long getDelayMs() {
        return delayMs;
    }
}
