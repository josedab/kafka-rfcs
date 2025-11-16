# Kafka SQL Engine

## Overview

The Kafka SQL Engine provides built-in SQL query capabilities for Apache Kafka, enabling real-time SQL queries on streams without external dependencies. This implementation is based on [RFC-0005: Built-in SQL Query Engine](../rfcs/0005-built-in-sql-engine.md).

## Features

- **SQL Query Parser**: Parse and validate SQL queries using Apache Calcite
- **Streaming SQL Extensions**: Support for windowing functions (TUMBLE, HOP, SESSION)
- **Kafka Metadata Functions**: Access Kafka-specific metadata (timestamp, partition, offset, key)
- **Physical Execution Engine**: Execute SQL queries on Kafka streams
- **State Management**: Manage query state with checkpointing
- **REST API**: HTTP API for executing and managing SQL queries
- **Kafka Streams Integration**: Compile SQL to Kafka Streams topology

## Architecture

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

## Usage

### Basic SQL Queries

```java
// Create SQL engine
KafkaSqlEngine sqlEngine = new KafkaSqlEngine();

// Parse a SQL query
String sql = "SELECT user_id, amount FROM purchases WHERE amount > 100";
StreamingQuery query = sqlEngine.parse(sql);

// Execute streaming query
String queryId = sqlEngine.executeStreaming(query);

// Check query status
QueryStatus status = sqlEngine.getQueryStatus(queryId);

// Stop query
sqlEngine.stopQuery(queryId);

// Close engine
sqlEngine.close();
```

### SQL Examples

#### Simple Filtering
```sql
SELECT user_id, amount, timestamp
FROM purchases
WHERE amount > 100.0
```

#### Aggregation
```sql
SELECT
    user_id,
    COUNT(*) as purchase_count,
    SUM(amount) as total_amount
FROM purchases
GROUP BY user_id
```

#### Using Kafka Metadata Functions
```sql
SELECT
    user_id,
    amount,
    KAFKA_TIMESTAMP() as event_time,
    KAFKA_PARTITION() as partition,
    KAFKA_OFFSET() as offset
FROM purchases
WHERE amount > 100
```

### REST API

```java
// Create REST controller
SqlQueryController controller = new SqlQueryController(sqlEngine);

// Execute query via API
SqlRequest request = new SqlRequest(
    "SELECT * FROM purchases WHERE amount > 100",
    true,  // streaming
    1000   // limit
);
QueryResult result = controller.executeQuery(request);
```

### Compiling SQL to Kafka Streams

```java
// Create compiler
SqlToStreamsCompiler compiler = new SqlToStreamsCompiler(sqlEngine);

// Compile SQL to Kafka Streams topology
String topology = compiler.compile(
    "SELECT user_id, COUNT(*) FROM purchases GROUP BY user_id"
);
System.out.println(topology);
```

## Core Components

### 1. KafkaSqlEngine
Main SQL engine that orchestrates parsing, validation, and execution of SQL queries.

**Location**: `org.apache.kafka.sql.KafkaSqlEngine`

### 2. KafkaStreamingSqlOperatorTable
Custom SQL operator table providing Kafka-specific streaming extensions.

**Location**: `org.apache.kafka.sql.operators.KafkaStreamingSqlOperatorTable`

**Functions**:
- `TUMBLE(timestamp, interval)` - Fixed-size time windows
- `HOP(timestamp, slide, size)` - Sliding time windows
- `SESSION(timestamp, gap)` - Session-based windows
- `TUMBLE_START(timestamp, interval)` - Window start time
- `TUMBLE_END(timestamp, interval)` - Window end time
- `KAFKA_TIMESTAMP()` - Record timestamp
- `KAFKA_PARTITION()` - Partition number
- `KAFKA_OFFSET()` - Record offset
- `KAFKA_KEY()` - Record key

### 3. StreamingQueryExecutor
Executes streaming SQL queries by converting logical plans to physical operators.

**Location**: `org.apache.kafka.sql.execution.StreamingQueryExecutor`

### 4. QueryStateManager
Manages state for streaming queries with checkpointing and restoration.

**Location**: `org.apache.kafka.sql.state.QueryStateManager`

### 5. SqlQueryController
REST API controller for executing and managing SQL queries.

**Location**: `org.apache.kafka.sql.api.SqlQueryController`

### 6. SqlToStreamsCompiler
Compiles SQL queries to Kafka Streams topology.

**Location**: `org.apache.kafka.sql.compiler.SqlToStreamsCompiler`

## Dependencies

- **Apache Calcite 1.35.0**: SQL parsing, validation, and optimization
- **Kafka Clients**: Core Kafka functionality
- **Kafka Streams**: Streaming topology integration

## Testing

Run unit tests:
```bash
./gradlew :sql-engine:test
```

Run integration tests:
```bash
./gradlew :sql-engine:integrationTest
```

## Implementation Status

This is an initial implementation providing the core framework for SQL query support in Kafka as described in RFC-0005.

**Phase 1 (Current)**:
- ✅ Apache Calcite integration
- ✅ Basic SQL parsing and validation
- ✅ Core streaming operators (SELECT, WHERE, GROUP BY)
- ✅ REST API for queries
- ✅ Kafka-specific SQL functions

**Phase 2 (Future)**:
- ⏳ Window functions implementation (TUMBLE, HOP, SESSION)
- ⏳ Stream-stream joins
- ⏳ Materialized views
- ⏳ Complex event processing (MATCH_RECOGNIZE)

**Phase 3 (Future)**:
- ⏳ Query optimization rules
- ⏳ Resource management
- ⏳ Monitoring and metrics
- ⏳ Security and authorization

## References

- [RFC-0005: Built-in SQL Query Engine](../rfcs/0005-built-in-sql-engine.md)
- [Apache Calcite](https://calcite.apache.org/)
- [Kafka Streams](https://kafka.apache.org/documentation/streams/)

## License

Licensed under the Apache License, Version 2.0.
