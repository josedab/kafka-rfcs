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
package org.apache.kafka.sql.execution.physical;

import org.apache.calcite.rel.RelNode;

/**
 * Represents a physical execution plan for a SQL query.
 */
public class PhysicalPlan {
    private final RelNode root;
    private final String queryId;

    public PhysicalPlan(RelNode root, String queryId) {
        this.root = root;
        this.queryId = queryId;
    }

    public RelNode getRoot() {
        return root;
    }

    public String getQueryId() {
        return queryId;
    }

    @Override
    public String toString() {
        return "PhysicalPlan{" +
               "queryId='" + queryId + '\'' +
               ", root=" + root +
               '}';
    }
}
