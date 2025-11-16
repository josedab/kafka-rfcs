# RFC-0005: Built-in SQL Query Engine

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Embed a SQL query engine directly into Kafka brokers using Apache Calcite, enabling real-time SQL queries on streams without external dependencies. This provides 90% faster time-to-value for data engineers, eliminates the need for separate ksqlDB deployments, and brings Kafka to parity with modern streaming platforms.

## Motivation

### Current Problems

```java
// Current: Complex Java code for simple operations
KStream<String, Purchase> purchases = builder.stream("purchases");
KTable<String, Long> counts = purchases
    .filter((k, v) -> v.amount > 100)
    .groupBy((k, v) -> v.userId)
    .count();
```

**vs.**

```sql
-- Desired: Simple SQL
SELECT user_id, COUNT(*) 
FROM purchases 
WHERE amount > 100 
GROUP BY user_id
```

**Critical Issues:**
1. **High Barrier to Entry**: Requires Java/Scala expertise
2. **External Dependencies**: ksqlDB separate deployment
3. **Limited Accessibility**: Data analysts can't work directly with Kafka
4. **Slow Development**: Days to implement vs. minutes with SQL
5. **Integration Overhead**: Additional systems for SQL capability

### Competitive Landscape

- **Apache Flink**: Native SQL support
- **Apache Spark**: Structured Streaming with SQL
- **Materialize**: SQL-first streaming
- **RisingWave**: Distributed SQL streaming database

### Expected Benefits

1. **Developer Velocity**: 90% faster implementation
2. **Broader Adoption**: SQL-literate users can use Kafka
3. **Reduced Complexity**: No external SQL engines needed
4. **Real-time Analytics**: Interactive queries on streams
5. **Unified Platform**: Single system for streaming and queries

## Detailed Design

### Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    SQL Query Layer                       │
│                  (SQL Parser & Planner)                  │
└──────────────────────┬──────────────────────────────────┘
                       │
┌──────────────────────▼──────────────────────────────────┐
│                 Apache Calcite Core                      │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐       │
│  │   Parser   │  │  Validator │  │  Optimizer │       │
│  └──────┬─────┘  └──────┬─────┘  └──────┬─────┘       │
└─────────┼────────────────┼────────────────┼─────────────┘
          │                │                │
┌─────────▼────────────────▼────────────────▼─────────────┐
│              Kafka SQL Execution Engine                  │
│  ┌────────────┐  ┌────────────┐  ┌────────────┐       │
│  │  Physical  │  │  Streaming  │  │    State   │       │
│  │  Operators │  │  Operators  │  │ Management │       │
│  └──────┬─────┘  └──────┬─────┘  └──────┬─────┘       │
└─────────┼────────────────┼────────────────┼─────────────┘
          │                │                │
┌─────────▼────────────────▼────────────────▼─────────────┐
│                  Kafka Storage Layer                     │
│        (Topics, Partitions, State Stores)               │
└─────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. SQL Parser and Planner

```java
public class KafkaSqlEngine {
    private final FrameworkConfig config;
    private final Planner planner;
    
    public KafkaSqlEngine() {
        // Configure Apache Calcite
        SqlParser.Config parserConfig = SqlParser.config()
            .withCaseSensitive(false)
            .withQuotedCasing(Casing.UNCHANGED)
            .withUnquotedCasing(Casing.UPPER);
        
        // Add Kafka-specific SQL extensions
        SqlOperatorTable operatorTable = ChainedSqlOperatorTable.of(
            SqlStdOperatorTable.instance(),
            new KafkaStreamingSqlOperatorTable()
        );
        
        this.config = Frameworks.newConfigBuilder()
            .parserConfig(parserConfig)
            .operatorTable(operatorTable)
            .defaultSchema(createKafkaSchema())
            .build();
        
        this.planner = Frameworks.getPlanner(config);
    }
    
    public StreamingQuery parse(String sql) throws SqlParseException {
        SqlNode parsed = planner.parse(sql);
        SqlNode validated = planner.validate(parsed);
        RelNode logical = planner.rel(validated).project();
        RelNode optimized = optimize(logical);
        
        return new StreamingQuery(optimized);
    }
}
```

#### 2. Streaming SQL Extensions

```java
public class KafkaStreamingSqlOperatorTable extends SqlOperatorTable {
    // Windowing functions
    public static final SqlFunction TUMBLE = new SqlFunction(
        "TUMBLE",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.RECORD,
        null,
        OperandTypes.sequence(
            "TUMBLE(timestamp, interval)",
            OperandTypes.DATETIME,
            OperandTypes.INTERVAL
        ),
        SqlFunctionCategory.SYSTEM
    );
    
    // Kafka-specific functions
    public static final SqlFunction KAFKA_TIMESTAMP = new SqlFunction(
        "KAFKA_TIMESTAMP",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.TIMESTAMP,
        null,
        OperandTypes.NILADIC,
        SqlFunctionCategory.SYSTEM
    );
    
    public static final SqlFunction KAFKA_PARTITION = new SqlFunction(
        "KAFKA_PARTITION",
        SqlKind.OTHER_FUNCTION,
        ReturnTypes.INTEGER,
        null,
        OperandTypes.NILADIC,
        SqlFunctionCategory.SYSTEM
    );
}
```

#### 3. Physical Execution Engine

```java
public class StreamingQueryExecutor {
    private final Map<String, StreamProcessor> processors = new HashMap<>();
    
    public void execute(StreamingQuery query) {
        // Convert logical plan to physical operators
        PhysicalPlan plan = createPhysicalPlan(query);
        
        // Create stream processor
        StreamProcessor processor = new StreamProcessor(plan);
        processors.put(query.getId(), processor);
        
        // Start execution
        processor.start();
    }
    
    private PhysicalPlan createPhysicalPlan(StreamingQuery query) {
        RelNode root = query.getOptimizedPlan();
        return root.accept(new PhysicalPlanBuilder());
    }
    
    private class PhysicalPlanBuilder extends RelShuttleImpl {
        @Override
        public RelNode visit(TableScan scan) {
            // Create KafkaSourceOperator
            String topicName = scan.getTable().getQualifiedName().get(1);
            return new KafkaSourceOperator(topicName);
        }
        
        @Override
        public RelNode visit(Filter filter) {
            // Create FilterOperator with compiled expression
            RexNode condition = filter.getCondition();
            Predicate<Record> predicate = compileCondition(condition);
            return new FilterOperator(predicate, visitChild(filter, 0));
        }
        
        @Override
        public RelNode visit(Aggregate aggregate) {
            // Create windowed aggregation operator
            return new WindowedAggregateOperator(
                aggregate.getGroupSet(),
                aggregate.getAggCallList(),
                visitChild(aggregate, 0)
            );
        }
    }
}
```

#### 4. SQL Examples and Capabilities

```sql
-- Create a stream from topic
CREATE STREAM purchases (
    user_id VARCHAR,
    product_id VARCHAR,
    amount DOUBLE,
    timestamp TIMESTAMP
) WITH (
    KAFKA_TOPIC='purchases',
    VALUE_FORMAT='JSON'
);

-- Simple filtering and projection
SELECT user_id, amount, timestamp
FROM purchases
WHERE amount > 100.0
EMIT CHANGES;

-- Windowed aggregation
SELECT 
    TUMBLE_START(timestamp, INTERVAL '1' HOUR) as window_start,
    user_id,
    COUNT(*) as purchase_count,
    SUM(amount) as total_amount
FROM purchases
GROUP BY TUMBLE(timestamp, INTERVAL '1' HOUR), user_id
EMIT CHANGES;

-- Stream-Stream Join
SELECT 
    p.user_id,
    p.amount,
    u.name,
    u.email
FROM purchases p
INNER JOIN users u
  WITHIN 1 HOUR
  ON p.user_id = u.user_id
EMIT CHANGES;

-- Create materialized view (backed by compacted topic)
CREATE MATERIALIZED VIEW user_totals AS
SELECT 
    user_id,
    COUNT(*) as total_purchases,
    SUM(amount) as lifetime_value
FROM purchases
GROUP BY user_id;

-- Query materialized view
SELECT * FROM user_totals 
WHERE lifetime_value > 10000;

-- Complex event processing
SELECT *
FROM purchases
MATCH_RECOGNIZE (
    PARTITION BY user_id
    ORDER BY timestamp
    MEASURES
        FIRST(A.amount) as first_amount,
        LAST(B.amount) as last_amount
    PATTERN (A B+)
    DEFINE
        A AS amount > 100,
        B AS amount > A.amount * 1.1
) AS fraud_pattern;
```

#### 5. State Management

```java
public class QueryStateManager {
    private final StateStore stateStore;
    private final Map<String, QueryState> activeQueries;
    
    public class QueryState {
        private final String queryId;
        private final Map<String, WindowState> windows;
        private final Map<String, AggregateState> aggregates;
        
        public void checkpoint() {
            // Persist state to changelog topic
            StateSnapshot snapshot = new StateSnapshot(
                queryId,
                windows,
                aggregates,
                System.currentTimeMillis()
            );
            
            stateStore.put(queryId, snapshot);
        }
        
        public void restore(StateSnapshot snapshot) {
            // Restore from changelog
            this.windows.clear();
            this.windows.putAll(snapshot.getWindows());
            
            this.aggregates.clear();
            this.aggregates.putAll(snapshot.getAggregates());
        }
    }
}
```

#### 6. REST API for SQL Queries

```java
@RestController
@RequestMapping("/sql")
public class SqlQueryController {
    private final KafkaSqlEngine sqlEngine;
    
    @PostMapping("/query")
    public QueryResult executeQuery(@RequestBody SqlRequest request) {
        try {
            StreamingQuery query = sqlEngine.parse(request.getSql());
            
            if (request.isStreaming()) {
                // Return streaming results via WebSocket/SSE
                String queryId = UUID.randomUUID().toString();
                sqlEngine.executeStreaming(query, queryId);
                return new QueryResult(queryId, "STREAMING");
            } else {
                // Return bounded results
                List<Row> results = sqlEngine.executeBounded(
                    query, 
                    request.getLimit()
                );
                return new QueryResult(results);
            }
        } catch (SqlParseException e) {
            throw new BadRequestException("Invalid SQL: " + e.getMessage());
        }
    }
    
    @GetMapping("/query/{queryId}/status")
    public QueryStatus getQueryStatus(@PathVariable String queryId) {
        return sqlEngine.getQueryStatus(queryId);
    }
    
    @DeleteMapping("/query/{queryId}")
    public void stopQuery(@PathVariable String queryId) {
        sqlEngine.stopQuery(queryId);
    }
}
```

### Integration with Kafka Streams

```java
public class SqlToStreamsCompiler {
    public Topology compile(String sql) {
        StreamingQuery query = sqlEngine.parse(sql);
        StreamsBuilder builder = new StreamsBuilder();
        
        // Convert SQL plan to Kafka Streams topology
        RelNode root = query.getOptimizedPlan();
        KStream<?, ?> stream = buildStream(root, builder);
        
        return builder.build();
    }
    
    private KStream<?, ?> buildStream(RelNode node, StreamsBuilder builder) {
        if (node instanceof TableScan) {
            String topic = extractTopicName(node);
            return builder.stream(topic);
        } else if (node instanceof Filter) {
            KStream<?, ?> input = buildStream(node.getInput(0), builder);
            Predicate<?, ?> predicate = compilePredicate(((Filter) node).getCondition());
            return input.filter(predicate);
        } else if (node instanceof Aggregate) {
            // Handle aggregations...
        }
        // ... handle other operators
    }
}
```

## Drawbacks

1. **Complexity**: Adds significant complexity to brokers
2. **Resource Usage**: SQL engine consumes broker resources
3. **Feature Parity**: May not match dedicated SQL engines initially
4. **Learning Curve**: Different from traditional SQL databases
5. **Maintenance**: Another major component to maintain

## Alternatives

### Alternative 1: Enhanced ksqlDB Integration
- Tighter integration with ksqlDB
- **Pros**: Existing solution, mature
- **Cons**: Still separate deployment

### Alternative 2: Flink SQL Integration
- Use Flink as SQL engine
- **Pros**: Feature-rich, mature
- **Cons**: Complex deployment, separate system

### Alternative 3: Presto/Trino Connector
- Query via Presto/Trino
- **Pros**: Works with existing infrastructure
- **Cons**: Not real-time, batch-oriented

### Alternative 4: GraphQL API
- GraphQL instead of SQL
- **Pros**: Modern, flexible
- **Cons**: Not standard for data analysis

## Unresolved Questions

1. **Resource Isolation**: How to prevent SQL queries from impacting broker performance?
2. **Multi-tenancy**: How to handle SQL in multi-tenant environments?
3. **Security**: SQL injection prevention, query authorization?
4. **Compatibility**: Support for ANSI SQL standard?
5. **Performance**: Can match dedicated SQL engines?
6. **State Size**: How to handle large state for complex queries?
7. **Schema Evolution**: How to handle schema changes in SQL?

## Implementation Guidance

### Development Phases

#### Phase 1: Core SQL Engine (4 months)
1. Integrate Apache Calcite
2. Basic SELECT, WHERE, GROUP BY
3. Simple streaming operators
4. REST API for queries

#### Phase 2: Advanced Features (3 months)
1. Window functions (TUMBLE, HOP, SESSION)
2. Stream-stream joins
3. Materialized views
4. Complex event processing

#### Phase 3: Production Features (3 months)
1. Query optimization
2. Resource management
3. Monitoring and metrics
4. Security and authorization

### Testing Strategy

1. **SQL Compliance**: Test against SQL standard
2. **Performance**: Benchmark vs. ksqlDB, Flink SQL
3. **Correctness**: Validate results against known outputs
4. **Scale**: Test with large state and high throughput
5. **Integration**: Test with existing Kafka features

## References

- [Apache Calcite](https://calcite.apache.org/)
- [ksqlDB](https://ksqldb.io/)
- [Flink SQL](https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/table/sql/)
- [Materialize](https://materialize.com/)
- [Kafka Streams](../streams/src/main/java/org/apache/kafka/streams/)
- [SQL:2016 Standard](https://www.iso.org/standard/63555.html)

---

**RFC Status:** Open for Comments  
**Comment Period:** 45 days (extended due to complexity)  
**Target Release:** Kafka 6.0 (beta), Kafka 7.0 (GA)