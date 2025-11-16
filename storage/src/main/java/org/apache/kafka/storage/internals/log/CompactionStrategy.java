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
package org.apache.kafka.storage.internals.log;

import org.apache.kafka.common.TopicPartition;

/**
 * Strategy interface for different log compaction approaches.
 * Implementations include the legacy single-threaded strategy and the new LSM-tree based
 * leveled compaction strategy.
 */
public interface CompactionStrategy {

    /**
     * Plan a compaction for the given topic partition.
     *
     * @param topicPartition The topic partition to compact
     * @param segments The log segments to consider for compaction
     * @return A compaction plan containing tasks to execute
     */
    CompactionPlan planCompaction(TopicPartition topicPartition, LogSegments segments);

    /**
     * Get the name of this compaction strategy.
     *
     * @return The strategy name
     */
    String name();

    /**
     * Execute a single compaction task.
     *
     * @param task The compaction task to execute
     * @return The result of the compaction
     */
    CompactionResult executeTask(CompactionTask task);

    /**
     * Clean up resources used by this strategy.
     */
    void close();
}
