# Kafka SQL Engine - Examples

This document provides comprehensive examples of SQL queries supported by the Kafka SQL Engine, based on RFC-0005.

## Table of Contents

1. [Basic Queries](#basic-queries)
2. [Filtering and Projection](#filtering-and-projection)
3. [Aggregations](#aggregations)
4. [Window Functions](#window-functions)
5. [Kafka Metadata Functions](#kafka-metadata-functions)
6. [Advanced Queries](#advanced-queries)

## Basic Queries

### Simple SELECT
```sql
-- Select all columns from a topic
SELECT * FROM purchases;

-- Select specific columns
SELECT user_id, product_id, amount FROM purchases;
```

## Filtering and Projection

### WHERE Clause
```sql
-- Filter by amount
SELECT user_id, amount, timestamp
FROM purchases
WHERE amount > 100.0;

-- Multiple conditions
SELECT user_id, product_id, amount
FROM purchases
WHERE amount > 100.0 AND user_id IS NOT NULL;
```

### Complex Filters
```sql
-- Using IN operator
SELECT * FROM purchases
WHERE product_id IN ('prod-1', 'prod-2', 'prod-3');

-- Using BETWEEN
SELECT * FROM purchases
WHERE amount BETWEEN 50 AND 500;
```

## Aggregations

### COUNT, SUM, AVG
```sql
-- Count all purchases
SELECT COUNT(*) as total_purchases FROM purchases;

-- Sum of amounts
SELECT user_id, SUM(amount) as total_amount
FROM purchases
GROUP BY user_id;

-- Average amount per user
SELECT user_id, AVG(amount) as avg_amount
FROM purchases
GROUP BY user_id;
```

### Multiple Aggregations
```sql
-- Combined aggregations
SELECT
    user_id,
    COUNT(*) as purchase_count,
    SUM(amount) as total_amount,
    AVG(amount) as avg_amount,
    MIN(amount) as min_amount,
    MAX(amount) as max_amount
FROM purchases
GROUP BY user_id;
```

### HAVING Clause
```sql
-- Filter aggregated results
SELECT
    user_id,
    COUNT(*) as purchase_count,
    SUM(amount) as total_amount
FROM purchases
GROUP BY user_id
HAVING COUNT(*) > 10 AND SUM(amount) > 1000;
```

## Window Functions

### Tumbling Windows
```sql
-- Fixed-size 1-hour windows
SELECT
    TUMBLE_START(timestamp, INTERVAL '1' HOUR) as window_start,
    user_id,
    COUNT(*) as purchase_count,
    SUM(amount) as total_amount
FROM purchases
GROUP BY TUMBLE(timestamp, INTERVAL '1' HOUR), user_id;
```

### Hopping Windows
```sql
-- Sliding windows: 5-minute slide, 1-hour window
SELECT
    user_id,
    COUNT(*) as purchase_count,
    SUM(amount) as total_amount
FROM purchases
GROUP BY HOP(timestamp, INTERVAL '5' MINUTE, INTERVAL '1' HOUR), user_id;
```

### Session Windows
```sql
-- Session windows with 30-minute gap
SELECT
    user_id,
    COUNT(*) as session_purchases,
    SUM(amount) as session_total
FROM purchases
GROUP BY SESSION(timestamp, INTERVAL '30' MINUTE), user_id;
```

## Kafka Metadata Functions

### Accessing Record Metadata
```sql
-- Get Kafka metadata with each record
SELECT
    user_id,
    amount,
    KAFKA_TIMESTAMP() as event_time,
    KAFKA_PARTITION() as partition,
    KAFKA_OFFSET() as offset,
    KAFKA_KEY() as record_key
FROM purchases
WHERE amount > 100;
```

### Filtering by Partition
```sql
-- Query specific partition
SELECT user_id, amount
FROM purchases
WHERE KAFKA_PARTITION() = 0;
```

### Ordering by Offset
```sql
-- Order results by offset
SELECT
    user_id,
    amount,
    KAFKA_OFFSET() as offset
FROM purchases
ORDER BY KAFKA_OFFSET()
LIMIT 100;
```

## Advanced Queries

### Multi-Group Aggregation
```sql
-- Group by multiple columns
SELECT
    user_id,
    product_id,
    COUNT(*) as purchase_count,
    SUM(amount) as total_spent
FROM purchases
GROUP BY user_id, product_id;
```

### Complex WHERE with Window
```sql
-- Windowed aggregation with filter
SELECT
    TUMBLE_START(timestamp, INTERVAL '1' HOUR) as hour,
    COUNT(*) as high_value_purchases,
    SUM(amount) as total_amount
FROM purchases
WHERE amount > 500
GROUP BY TUMBLE(timestamp, INTERVAL '1' HOUR);
```

### Subqueries (Future)
```sql
-- Note: Subquery support planned for Phase 2
-- SELECT user_id, amount
-- FROM purchases
-- WHERE amount > (SELECT AVG(amount) FROM purchases);
```

## Java API Examples

### Execute Simple Query
```java
KafkaSqlEngine engine = new KafkaSqlEngine();

String sql = "SELECT user_id, COUNT(*) FROM purchases GROUP BY user_id";
StreamingQuery query = engine.parse(sql);

// Execute as streaming query
String queryId = engine.executeStreaming(query);

// Check status
QueryStatus status = engine.getQueryStatus(queryId);
System.out.println("Query state: " + status.getState());

// Stop query
engine.stopQuery(queryId);
engine.close();
```

### Execute Bounded Query
```java
KafkaSqlEngine engine = new KafkaSqlEngine();

String sql = "SELECT * FROM purchases WHERE amount > 100";
StreamingQuery query = engine.parse(sql);

// Get up to 1000 results
QueryResult result = engine.executeBounded(query, 1000);

// Process results
for (QueryResult.Row row : result.getRows()) {
    System.out.println(row.getValues());
}

engine.close();
```

### Using REST API
```java
SqlQueryController controller = new SqlQueryController(engine);

// Create request
SqlQueryController.SqlRequest request = new SqlQueryController.SqlRequest(
    "SELECT user_id, SUM(amount) FROM purchases GROUP BY user_id",
    true,  // streaming
    0      // no limit
);

// Execute query
QueryResult result = controller.executeQuery(request);
System.out.println("Query ID: " + result.getQueryId());
System.out.println("Status: " + result.getStatus());
```

### Compile to Kafka Streams
```java
SqlToStreamsCompiler compiler = new SqlToStreamsCompiler(engine);

String sql = "SELECT user_id, COUNT(*) FROM purchases " +
            "WHERE amount > 100 GROUP BY user_id";

// Get topology description
String topology = compiler.compile(sql);
System.out.println(topology);
```

## Performance Tips

1. **Use Filters Early**: Apply WHERE clauses before aggregations to reduce data volume
   ```sql
   -- Good
   SELECT user_id, COUNT(*)
   FROM purchases
   WHERE amount > 100
   GROUP BY user_id;

   -- Less efficient
   SELECT user_id, COUNT(*)
   FROM purchases
   GROUP BY user_id
   HAVING SUM(amount) > 100;
   ```

2. **Window Size**: Choose appropriate window sizes for your use case
   - Smaller windows = more frequent updates, more state
   - Larger windows = less frequent updates, less state

3. **Limit Results**: Use LIMIT for bounded queries to control memory usage
   ```sql
   SELECT * FROM purchases LIMIT 1000;
   ```

## Notes

- All queries operate on Kafka topics as if they were tables
- Queries with GROUP BY or windows maintain state
- Use EMIT CHANGES for continuous queries (future feature)
- Window functions require timestamp column

## See Also

- [README.md](README.md) - Main documentation
- [RFC-0005](../rfcs/0005-built-in-sql-engine.md) - Complete RFC specification
