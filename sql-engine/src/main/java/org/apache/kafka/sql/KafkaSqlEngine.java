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
package org.apache.kafka.sql;

import org.apache.calcite.config.Lex;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.schema.SchemaPlus;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.tools.FrameworkConfig;
import org.apache.calcite.tools.Frameworks;
import org.apache.calcite.tools.Planner;
import org.apache.calcite.tools.RelConversionException;
import org.apache.calcite.tools.ValidationException;
import org.apache.kafka.sql.execution.StreamingQuery;
import org.apache.kafka.sql.execution.StreamingQueryExecutor;
import org.apache.kafka.sql.schema.KafkaSchemaFactory;
import org.apache.kafka.sql.optimizer.KafkaRelOptimizer;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.UUID;

/**
 * Main SQL engine for Kafka using Apache Calcite.
 * This engine enables SQL queries on Kafka streams and topics.
 */
public class KafkaSqlEngine {
    private final FrameworkConfig config;
    private final StreamingQueryExecutor executor;
    private final Map<String, StreamingQuery> activeQueries;

    public KafkaSqlEngine() {
        this(new KafkaSchemaFactory().create());
    }

    public KafkaSqlEngine(SchemaPlus schema) {
        // Configure Apache Calcite SQL parser
        SqlParser.Config parserConfig = SqlParser.config()
            .withLex(Lex.MYSQL)
            .withCaseSensitive(false);

        // Build framework configuration
        this.config = Frameworks.newConfigBuilder()
            .parserConfig(parserConfig)
            .defaultSchema(schema)
            .build();

        this.executor = new StreamingQueryExecutor();
        this.activeQueries = new ConcurrentHashMap<>();
    }

    /**
     * Parse and validate a SQL query.
     *
     * @param sql The SQL query string
     * @return A StreamingQuery object representing the parsed and optimized query
     * @throws SqlParseException if the SQL is invalid
     */
    public StreamingQuery parse(String sql) throws SqlParseException {
        try (Planner planner = Frameworks.getPlanner(config)) {
            // Parse SQL
            SqlNode parsed = planner.parse(sql);

            // Validate SQL
            SqlNode validated = planner.validate(parsed);

            // Convert to relational algebra
            RelNode logical = planner.rel(validated).project();

            // Optimize logical plan
            RelNode optimized = optimize(logical);

            return new StreamingQuery(UUID.randomUUID().toString(), sql, optimized);
        } catch (ValidationException | RelConversionException e) {
            throw new SqlParseException("Failed to parse SQL: " + e.getMessage(),
                                       0, 0, 0, 0, null, e);
        }
    }

    /**
     * Execute a streaming query.
     *
     * @param query The parsed streaming query
     * @return The query ID
     */
    public String executeStreaming(StreamingQuery query) {
        String queryId = query.getId();
        activeQueries.put(queryId, query);
        executor.execute(query);
        return queryId;
    }

    /**
     * Execute a bounded query with a limit.
     *
     * @param query The parsed streaming query
     * @param limit Maximum number of results to return
     * @return Query results
     */
    public QueryResult executeBounded(StreamingQuery query, int limit) {
        return executor.executeBounded(query, limit);
    }

    /**
     * Get the status of a running query.
     *
     * @param queryId The query identifier
     * @return Query status
     */
    public QueryStatus getQueryStatus(String queryId) {
        StreamingQuery query = activeQueries.get(queryId);
        if (query == null) {
            return new QueryStatus(queryId, QueryStatus.State.NOT_FOUND);
        }
        return executor.getQueryStatus(queryId);
    }

    /**
     * Stop a running query.
     *
     * @param queryId The query identifier
     */
    public void stopQuery(String queryId) {
        StreamingQuery query = activeQueries.remove(queryId);
        if (query != null) {
            executor.stopQuery(queryId);
        }
    }

    /**
     * Optimize the logical plan using Kafka-specific optimizations.
     *
     * @param logical The logical plan
     * @return The optimized plan
     */
    private RelNode optimize(RelNode logical) {
        KafkaRelOptimizer optimizer = new KafkaRelOptimizer();
        return optimizer.optimize(logical);
    }

    /**
     * Close the SQL engine and release resources.
     */
    public void close() {
        // Stop all active queries
        activeQueries.keySet().forEach(this::stopQuery);
        executor.shutdown();
    }
}
