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
package org.apache.kafka.storage.columnar.query;

/**
 * Cost-based query optimizer
 */
public class CostBasedOptimizer {

    /**
     * Select the best physical plan based on cost estimates
     */
    public PhysicalPlan selectBestPlan(LogicalPlan logicalPlan, TableStatistics stats) {
        // TODO: Generate alternative plans and select lowest cost
        PhysicalPlan plan = new PhysicalPlan();
        return plan;
    }

    /**
     * Estimate cost of a physical plan
     */
    public double estimateCost(PhysicalPlan plan, TableStatistics stats) {
        // TODO: Calculate cost based on:
        // - CPU cost
        // - IO cost
        // - Memory cost
        return 0.0;
    }
}
