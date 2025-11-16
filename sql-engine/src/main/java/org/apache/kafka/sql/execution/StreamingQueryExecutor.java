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
package org.apache.kafka.sql.execution;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Aggregate;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.core.Project;
import org.apache.calcite.rel.RelShuttleImpl;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rel.logical.LogicalAggregate;
import org.apache.calcite.rex.RexNode;
import org.apache.kafka.sql.QueryResult;
import org.apache.kafka.sql.QueryStatus;
import org.apache.kafka.sql.execution.physical.PhysicalPlan;
import org.apache.kafka.sql.execution.physical.StreamProcessor;
import org.apache.kafka.sql.execution.operators.FilterOperator;
import org.apache.kafka.sql.execution.operators.KafkaSourceOperator;
import org.apache.kafka.sql.execution.operators.ProjectOperator;
import org.apache.kafka.sql.execution.operators.WindowedAggregateOperator;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Predicate;

/**
 * Executor for streaming SQL queries.
 * Converts logical plans to physical operators and manages execution.
 */
public class StreamingQueryExecutor {
    private final Map<String, StreamProcessor> processors = new ConcurrentHashMap<>();
    private final Map<String, QueryStatus> queryStatuses = new ConcurrentHashMap<>();

    /**
     * Execute a streaming query asynchronously.
     *
     * @param query The streaming query to execute
     */
    public void execute(StreamingQuery query) {
        // Convert logical plan to physical operators
        PhysicalPlan plan = createPhysicalPlan(query);

        // Create stream processor
        StreamProcessor processor = new StreamProcessor(plan);
        processors.put(query.getId(), processor);

        // Update status
        queryStatuses.put(query.getId(),
            new QueryStatus(query.getId(), QueryStatus.State.RUNNING));

        // Start execution in background
        processor.start();
    }

    /**
     * Execute a bounded query and return results.
     *
     * @param query The streaming query to execute
     * @param limit Maximum number of results
     * @return Query results
     */
    public QueryResult executeBounded(StreamingQuery query, int limit) {
        PhysicalPlan plan = createPhysicalPlan(query);
        StreamProcessor processor = new StreamProcessor(plan);

        // Execute and collect results
        List<QueryResult.Row> rows = new ArrayList<>();
        processor.setResultConsumer(row -> {
            if (rows.size() < limit) {
                rows.add(row);
            }
        });

        processor.startSync(limit);

        return new QueryResult(rows);
    }

    /**
     * Get the status of a running query.
     *
     * @param queryId The query identifier
     * @return Query status
     */
    public QueryStatus getQueryStatus(String queryId) {
        return queryStatuses.getOrDefault(queryId,
            new QueryStatus(queryId, QueryStatus.State.NOT_FOUND));
    }

    /**
     * Stop a running query.
     *
     * @param queryId The query identifier
     */
    public void stopQuery(String queryId) {
        StreamProcessor processor = processors.remove(queryId);
        if (processor != null) {
            processor.stop();
            queryStatuses.put(queryId,
                new QueryStatus(queryId, QueryStatus.State.STOPPED));
        }
    }

    /**
     * Shutdown the executor and stop all queries.
     */
    public void shutdown() {
        processors.values().forEach(StreamProcessor::stop);
        processors.clear();
        queryStatuses.clear();
    }

    /**
     * Create a physical execution plan from a logical plan.
     *
     * @param query The streaming query
     * @return Physical execution plan
     */
    private PhysicalPlan createPhysicalPlan(StreamingQuery query) {
        RelNode root = query.getOptimizedPlan();
        PhysicalPlanBuilder builder = new PhysicalPlanBuilder();
        RelNode physical = root.accept(builder);
        return new PhysicalPlan(physical, query.getId());
    }

    /**
     * Visitor that converts logical operators to physical operators.
     */
    private static class PhysicalPlanBuilder extends RelShuttleImpl {

        @Override
        public RelNode visit(TableScan scan) {
            // Extract topic name from table
            String topicName = scan.getTable().getQualifiedName().get(
                scan.getTable().getQualifiedName().size() - 1);

            // Create Kafka source operator
            return new KafkaSourceOperator(topicName, scan.getRowType());
        }

        @Override
        public RelNode visit(LogicalFilter filter) {
            // Create filter operator with compiled expression
            RelNode input = visitChild(filter, 0, filter.getInput());
            RexNode condition = filter.getCondition();

            return new FilterOperator(condition, input);
        }

        @Override
        public RelNode visit(LogicalProject project) {
            // Create projection operator
            RelNode input = visitChild(project, 0, project.getInput());
            return new ProjectOperator(project.getProjects(), input);
        }

        @Override
        public RelNode visit(LogicalAggregate aggregate) {
            // Create windowed aggregation operator
            RelNode input = visitChild(aggregate, 0, aggregate.getInput());

            return new WindowedAggregateOperator(
                aggregate.getGroupSet(),
                aggregate.getAggCallList(),
                input
            );
        }
    }
}
