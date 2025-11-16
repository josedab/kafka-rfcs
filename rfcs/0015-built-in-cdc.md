# RFC-0015: Built-in Change Data Capture

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Introduce native Change Data Capture (CDC) capabilities directly into Kafka, eliminating the need for external connectors. This provides automatic database change streaming with sub-second latency, schema evolution support, and transaction consistency, reducing CDC complexity by 90% while improving reliability and performance.

## Motivation

### Current Problems

```java
// Current: Complex external CDC setup
// Need Kafka Connect + Debezium + Database plugins
// Configuration scattered across multiple systems
// Fragile, hard to debug, performance issues
```

**Critical Issues:**
1. **Complex Setup**: Multiple components to configure
2. **Performance Overhead**: Extra hops, serialization
3. **Schema Management**: Manual schema registry setup
4. **Transaction Boundaries**: Lost in translation
5. **Operational Complexity**: Multiple failure points

### Expected Benefits

1. **Zero-Configuration CDC**: Automatic change capture
2. **Sub-Second Latency**: Direct integration
3. **Transaction Preservation**: Maintain ACID boundaries
4. **Schema Evolution**: Automatic handling
5. **90% Simpler Operations**: Single system to manage

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                    CDC Control Plane                     │
│           (Discovery, Configuration, Monitoring)         │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                  CDC Capture Engine                      │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Binary  │  │  Query   │  │  Trigger │             │
│  │   Log    │  │   Log    │  │   Based  │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│               Change Processing Pipeline                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Schema  │  │Transform │  │  Filter  │             │
│  │Evolution │  │  Engine  │  │  Engine  │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                   Kafka Topics Layer                     │
│      (Change Events, Schema History, Snapshots)          │
└─────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. Database Capture Agents

```java
public abstract class DatabaseCaptureAgent {
    protected final DatabaseConnection connection;
    protected final CaptureConfiguration config;
    protected final ChangeEventProducer producer;
    protected final SchemaTracker schemaTracker;
    
    public abstract void startCapture();
    public abstract void stopCapture();
    public abstract CapturePosition getCurrentPosition();
    public abstract void seekToPosition(CapturePosition position);
}

// MySQL Binary Log Reader
public class MySQLCaptureAgent extends DatabaseCaptureAgent {
    private final BinaryLogClient binlogClient;
    private final GTIDSet startingGtidSet;
    private final TableMapCache tableCache;
    
    @Override
    public void startCapture() {
        // Initialize binary log client
        binlogClient = new BinaryLogClient(
            config.getHostname(),
            config.getPort(),
            config.getUsername(),
            config.getPassword()
        );
        
        // Set starting position
        if (startingGtidSet != null) {
            binlogClient.setGtidSet(startingGtidSet.toString());
        } else {
            binlogClient.setBinlogFilename(config.getBinlogFile());
            binlogClient.setBinlogPosition(config.getBinlogPosition());
        }
        
        // Register event listeners
        binlogClient.registerEventListener(new BinaryLogEventListener());
        
        // Start streaming
        binlogClient.connect();
    }
    
    private class BinaryLogEventListener implements EventListener {
        @Override
        public void onEvent(Event event) {
            EventHeader header = event.getHeader();
            EventType eventType = header.getEventType();
            
            switch (eventType) {
                case TABLE_MAP:
                    handleTableMapEvent((TableMapEventData) event.getData());
                    break;
                    
                case WRITE_ROWS:
                case EXT_WRITE_ROWS:
                    handleInsertEvent((WriteRowsEventData) event.getData());
                    break;
                    
                case UPDATE_ROWS:
                case EXT_UPDATE_ROWS:
                    handleUpdateEvent((UpdateRowsEventData) event.getData());
                    break;
                    
                case DELETE_ROWS:
                case EXT_DELETE_ROWS:
                    handleDeleteEvent((DeleteRowsEventData) event.getData());
                    break;
                    
                case QUERY:
                    handleDDLEvent((QueryEventData) event.getData());
                    break;
                    
                case XID:
                    handleTransactionCommit((XidEventData) event.getData());
                    break;
            }
        }
        
        private void handleInsertEvent(WriteRowsEventData data) {
            TableInfo tableInfo = tableCache.get(data.getTableId());
            
            for (Object[] row : data.getRows()) {
                ChangeEvent event = new ChangeEvent(
                    ChangeType.INSERT,
                    tableInfo.getDatabaseName(),
                    tableInfo.getTableName(),
                    null,  // No before state for INSERT
                    convertRow(row, tableInfo),
                    getCurrentTimestamp(),
                    getCurrentGTID()
                );
                
                // Add transaction context if in transaction
                if (isInTransaction()) {
                    event.setTransactionId(getCurrentTransactionId());
                    event.setTransactionEventNumber(getTransactionEventNumber());
                }
                
                producer.send(event);
            }
        }
        
        private void handleUpdateEvent(UpdateRowsEventData data) {
            TableInfo tableInfo = tableCache.get(data.getTableId());
            
            for (Map.Entry<Object[], Object[]> row : data.getRows()) {
                ChangeEvent event = new ChangeEvent(
                    ChangeType.UPDATE,
                    tableInfo.getDatabaseName(),
                    tableInfo.getTableName(),
                    convertRow(row.getKey(), tableInfo),   // Before
                    convertRow(row.getValue(), tableInfo),  // After
                    getCurrentTimestamp(),
                    getCurrentGTID()
                );
                
                producer.send(event);
            }
        }
    }
}

// PostgreSQL Logical Replication
public class PostgreSQLCaptureAgent extends DatabaseCaptureAgent {
    private final PGReplicationConnection replicationConnection;
    private final LogicalReplicationSlot slot;
    private final DecoderPlugin decoder;
    
    @Override
    public void startCapture() {
        // Create replication slot if not exists
        if (!slotExists()) {
            createReplicationSlot();
        }
        
        // Start logical replication
        PGReplicationStream stream = replicationConnection
            .startReplication(slot, decoder, config.getStartLSN());
        
        // Process changes
        while (!stopped) {
            ByteBuffer message = stream.readPending();
            
            if (message != null) {
                processReplicationMessage(message);
                
                // Send feedback
                stream.setAppliedLSN(stream.getLastReceiveLSN());
                stream.setFlushedLSN(stream.getLastReceiveLSN());
                stream.forceUpdateStatus();
            }
        }
    }
    
    private void processReplicationMessage(ByteBuffer buffer) {
        char messageType = (char) buffer.get();
        
        switch (messageType) {
            case 'B': // BEGIN
                handleBeginTransaction(buffer);
                break;
                
            case 'C': // COMMIT
                handleCommitTransaction(buffer);
                break;
                
            case 'I': // INSERT
                handleInsert(buffer);
                break;
                
            case 'U': // UPDATE
                handleUpdate(buffer);
                break;
                
            case 'D': // DELETE
                handleDelete(buffer);
                break;
                
            case 'T': // TRUNCATE
                handleTruncate(buffer);
                break;
                
            case 'R': // RELATION (schema)
                handleRelation(buffer);
                break;
        }
    }
}
```

#### 2. Schema Evolution Manager

```java
public class SchemaEvolutionManager {
    private final SchemaRegistry registry;
    private final Map<TableIdentifier, TableSchema> schemaCache;
    private final SchemaCompatibilityChecker compatibilityChecker;
    
    public void handleSchemaChange(SchemaChangeEvent event) {
        TableIdentifier tableId = event.getTableIdentifier();
        TableSchema oldSchema = schemaCache.get(tableId);
        TableSchema newSchema = event.getNewSchema();
        
        // Check compatibility
        CompatibilityResult compatibility = compatibilityChecker.check(
            oldSchema, 
            newSchema
        );
        
        if (compatibility.isCompatible()) {
            // Register new schema version
            int version = registry.register(tableId, newSchema);
            
            // Update cache
            schemaCache.put(tableId, newSchema);
            
            // Generate migration if needed
            if (compatibility.requiresMigration()) {
                Migration migration = generateMigration(oldSchema, newSchema);
                applyMigration(migration);
            }
            
            // Notify consumers
            publishSchemaChangeEvent(tableId, version, newSchema);
        } else {
            handleIncompatibleChange(tableId, oldSchema, newSchema);
        }
    }
    
    private Migration generateMigration(TableSchema from, TableSchema to) {
        Migration migration = new Migration();
        
        // Handle added columns
        for (Column column : to.getColumns()) {
            if (!from.hasColumn(column.getName())) {
                migration.addStep(new AddColumnStep(
                    column.getName(),
                    column.getType(),
                    column.getDefaultValue()
                ));
            }
        }
        
        // Handle removed columns
        for (Column column : from.getColumns()) {
            if (!to.hasColumn(column.getName())) {
                migration.addStep(new DropColumnStep(column.getName()));
            }
        }
        
        // Handle type changes
        for (Column newColumn : to.getColumns()) {
            Column oldColumn = from.getColumn(newColumn.getName());
            if (oldColumn != null && !oldColumn.getType().equals(newColumn.getType())) {
                migration.addStep(new AlterColumnTypeStep(
                    newColumn.getName(),
                    oldColumn.getType(),
                    newColumn.getType()
                ));
            }
        }
        
        return migration;
    }
    
    // Automatic type mapping
    public class TypeMapper {
        private final Map<DatabaseType, Map<String, KafkaType>> typeMappings;
        
        public KafkaType mapType(DatabaseType dbType, String nativeType) {
            Map<String, KafkaType> dbMappings = typeMappings.get(dbType);
            
            // Direct mapping
            KafkaType kafkaType = dbMappings.get(nativeType.toUpperCase());
            if (kafkaType != null) {
                return kafkaType;
            }
            
            // Pattern matching
            if (nativeType.matches("VARCHAR\\(\\d+\\)")) {
                return KafkaType.STRING;
            } else if (nativeType.matches("DECIMAL\\(\\d+,\\d+\\)")) {
                return KafkaType.DECIMAL;
            } else if (nativeType.startsWith("TIMESTAMP")) {
                return KafkaType.TIMESTAMP;
            }
            
            // Default mapping
            return KafkaType.STRING;
        }
    }
}
```

#### 3. Transaction Boundary Preservation

```java
public class TransactionBoundaryTracker {
    private final Map<String, TransactionState> activeTransactions;
    private final TransactionBuffer buffer;
    private final long transactionTimeout;
    
    public void handleTransactionEvent(TransactionEvent event) {
        String txId = event.getTransactionId();
        
        switch (event.getType()) {
            case BEGIN:
                beginTransaction(txId, event.getTimestamp());
                break;
                
            case DATA_CHANGE:
                addToTransaction(txId, event.getChangeEvent());
                break;
                
            case COMMIT:
                commitTransaction(txId, event.getCommitTimestamp());
                break;
                
            case ROLLBACK:
                rollbackTransaction(txId);
                break;
        }
    }
    
    private void beginTransaction(String txId, long timestamp) {
        TransactionState state = new TransactionState(txId, timestamp);
        activeTransactions.put(txId, state);
        
        // Start timeout timer
        scheduleTimeout(txId, transactionTimeout);
    }
    
    private void addToTransaction(String txId, ChangeEvent change) {
        TransactionState state = activeTransactions.get(txId);
        if (state != null) {
            state.addChange(change);
            
            // Buffer change until commit
            buffer.add(txId, change);
        } else {
            // Non-transactional change
            publishChange(change);
        }
    }
    
    private void commitTransaction(String txId, long commitTimestamp) {
        TransactionState state = activeTransactions.remove(txId);
        if (state != null) {
            // Create transaction envelope
            TransactionEnvelope envelope = new TransactionEnvelope(
                txId,
                state.getBeginTimestamp(),
                commitTimestamp,
                state.getChanges()
            );
            
            // Publish as atomic unit
            publishTransaction(envelope);
            
            // Clear buffer
            buffer.clear(txId);
        }
    }
    
    private void publishTransaction(TransactionEnvelope envelope) {
        // Send all changes in a single Kafka transaction
        producer.beginTransaction();
        
        try {
            // Send transaction begin marker
            producer.send(new ProducerRecord<>(
                getTransactionTopic(),
                envelope.getTransactionId(),
                new TransactionMarker(MarkerType.BEGIN, envelope)
            ));
            
            // Send all changes
            for (ChangeEvent change : envelope.getChanges()) {
                change.setTransactionId(envelope.getTransactionId());
                producer.send(new ProducerRecord<>(
                    getChangeTopic(change),
                    change.getKey(),
                    change
                ));
            }
            
            // Send transaction end marker
            producer.send(new ProducerRecord<>(
                getTransactionTopic(),
                envelope.getTransactionId(),
                new TransactionMarker(MarkerType.COMMIT, envelope)
            ));
            
            producer.commitTransaction();
        } catch (Exception e) {
            producer.abortTransaction();
            throw new CDCException("Failed to publish transaction", e);
        }
    }
}
```

#### 4. Initial Snapshot Manager

```java
public class SnapshotManager {
    private final DatabaseConnection connection;
    private final SnapshotStrategy strategy;
    private final ParallelProcessor processor;
    
    public void createInitialSnapshot(SnapshotRequest request) {
        SnapshotContext context = new SnapshotContext(request);
        
        // Determine snapshot strategy
        SnapshotStrategy strategy = selectStrategy(request);
        
        // Start snapshot
        switch (strategy) {
            case BLOCKING:
                performBlockingSnapshot(context);
                break;
                
            case INCREMENTAL:
                performIncrementalSnapshot(context);
                break;
                
            case PARALLEL:
                performParallelSnapshot(context);
                break;
        }
    }
    
    private void performIncrementalSnapshot(SnapshotContext context) {
        // Use watermarking for incremental snapshot
        WatermarkManager watermarks = new WatermarkManager();
        
        // Phase 1: Start CDC capture
        startCDCCapture(context);
        
        // Phase 2: Chunk-based snapshot
        List<TableChunk> chunks = partitionTables(context.getTables());
        
        for (TableChunk chunk : chunks) {
            // Set low watermark
            Watermark lowWatermark = watermarks.createWatermark();
            
            // Read chunk data
            List<Row> rows = readChunk(chunk);
            
            // Set high watermark
            Watermark highWatermark = watermarks.createWatermark();
            
            // Process rows
            for (Row row : rows) {
                SnapshotEvent event = new SnapshotEvent(
                    chunk.getTable(),
                    row,
                    lowWatermark,
                    highWatermark
                );
                
                publishSnapshotEvent(event);
            }
            
            // Process CDC events between watermarks
            List<ChangeEvent> changes = getCDCEventsBetween(
                chunk.getTable(),
                lowWatermark,
                highWatermark
            );
            
            for (ChangeEvent change : changes) {
                // Deduplicate with snapshot
                if (!isDuplicate(change, rows)) {
                    publishChange(change);
                }
            }
        }
        
        // Phase 3: Switch to pure CDC
        completeSnapshot(context);
    }
    
    private void performParallelSnapshot(SnapshotContext context) {
        int parallelism = config.getSnapshotParallelism();
        ExecutorService executor = Executors.newFixedThreadPool(parallelism);
        
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        
        for (Table table : context.getTables()) {
            // Partition table by primary key ranges
            List<KeyRange> ranges = partitionByKey(table);
            
            for (KeyRange range : ranges) {
                CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
                    snapshotKeyRange(table, range);
                }, executor);
                
                futures.add(future);
            }
        }
        
        // Wait for completion
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
            .join();
    }
    
    private void snapshotKeyRange(Table table, KeyRange range) {
        String query = String.format(
            "SELECT * FROM %s WHERE %s >= ? AND %s < ?",
            table.getName(),
            table.getPrimaryKey(),
            table.getPrimaryKey()
        );
        
        try (PreparedStatement stmt = connection.prepareStatement(query)) {
            stmt.setObject(1, range.getStart());
            stmt.setObject(2, range.getEnd());
            
            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    Row row = extractRow(rs, table);
                    
                    SnapshotEvent event = new SnapshotEvent(
                        table,
                        row,
                        SnapshotType.INITIAL
                    );
                    
                    publishSnapshotEvent(event);
                }
            }
        }
    }
}
```

#### 5. Filter and Transformation Engine

```java
public class CDCFilterEngine {
    private final List<Filter> filters;
    private final List<Transformer> transformers;
    
    public ChangeEvent processChange(ChangeEvent event) {
        // Apply filters
        for (Filter filter : filters) {
            if (!filter.accept(event)) {
                return null; // Filtered out
            }
        }
        
        // Apply transformations
        ChangeEvent transformed = event;
        for (Transformer transformer : transformers) {
            transformed = transformer.transform(transformed);
        }
        
        return transformed;
    }
    
    // Built-in filters
    public interface Filter {
        boolean accept(ChangeEvent event);
    }
    
    public class TableFilter implements Filter {
        private final Set<String> includedTables;
        private final Set<String> excludedTables;
        
        @Override
        public boolean accept(ChangeEvent event) {
            String table = event.getTableName();
            
            if (!includedTables.isEmpty() && !includedTables.contains(table)) {
                return false;
            }
            
            if (excludedTables.contains(table)) {
                return false;
            }
            
            return true;
        }
    }
    
    public class ColumnFilter implements Filter {
        private final Map<String, Set<String>> includedColumns;
        
        @Override
        public boolean accept(ChangeEvent event) {
            Set<String> allowed = includedColumns.get(event.getTableName());
            
            if (allowed != null) {
                // Filter columns
                Map<String, Object> filtered = new HashMap<>();
                for (String column : allowed) {
                    filtered.put(column, event.getAfter().get(column));
                }
                event.setAfter(filtered);
            }
            
            return true;
        }
    }
    
    // Built-in transformers
    public class MaskingTransformer implements Transformer {
        private final Map<String, List<String>> sensitiveColumns;
        
        @Override
        public ChangeEvent transform(ChangeEvent event) {
            List<String> columns = sensitiveColumns.get(event.getTableName());
            
            if (columns != null) {
                for (String column : columns) {
                    maskColumn(event.getAfter(), column);
                    maskColumn(event.getBefore(), column);
                }
            }
            
            return event;
        }
        
        private void maskColumn(Map<String, Object> data, String column) {
            if (data != null && data.containsKey(column)) {
                Object value = data.get(column);
                data.put(column, mask(value));
            }
        }
        
        private Object mask(Object value) {
            if (value instanceof String) {
                String str = (String) value;
                return str.replaceAll(".", "*");
            }
            return "***";
        }
    }
    
    // Expression-based transformer
    public class ExpressionTransformer implements Transformer {
        private final ScriptEngine engine;
        private final CompiledScript script;
        
        @Override
        public ChangeEvent transform(ChangeEvent event) {
            Bindings bindings = engine.createBindings();
            bindings.put("event", event);
            bindings.put("op", event.getOperation());
            bindings.put("before", event.getBefore());
            bindings.put("after", event.getAfter());
            
            try {
                script.eval(bindings);
                return event;
            } catch (ScriptException e) {
                throw new TransformationException("Script failed", e);
            }
        }
    }
}
```

#### 6. CDC Monitoring and Management

```java
public class CDCMonitor {
    private final MetricRegistry metrics;
    private final HealthCheckRegistry healthChecks;
    private final AlertManager alertManager;
    
    public void monitorCDC(CDCAgent agent) {
        // Lag monitoring
        metrics.register("cdc.lag.seconds", new Gauge<Long>() {
            @Override
            public Long getValue() {
                CapturePosition current = agent.getCurrentPosition();
                CapturePosition head = agent.getDatabaseHead();
                return calculateLag(current, head);
            }
        });
        
        // Throughput monitoring
        metrics.register("cdc.events.per.second", 
            new Meter());
        
        // Error rate
        metrics.register("cdc.errors.per.minute",
            new Meter());
        
        // Health checks
        healthChecks.register("database.connection", new HealthCheck() {
            @Override
            protected Result check() {
                if (agent.isDatabaseConnected()) {
                    return Result.healthy();
                }
                return Result.unhealthy("Database disconnected");
            }
        });
        
        healthChecks.register("cdc.lag", new HealthCheck() {
            @Override
            protected Result check() {
                long lagSeconds = metrics.getGauges()
                    .get("cdc.lag.seconds").getValue();
                
                if (lagSeconds > config.getMaxLagSeconds()) {
                    return Result.unhealthy("Lag too high: " + lagSeconds);
                }
                return Result.healthy();
            }
        });
        
        // Alert rules
        alertManager.addRule(new AlertRule(
            "HighCDCLag",
            () -> metrics.getGauges().get("cdc.lag.seconds").getValue() > 60,
            AlertSeverity.WARNING,
            "CDC lag exceeds 60 seconds"
        ));
        
        alertManager.addRule(new AlertRule(
            "CDCStalled",
            () -> !hasProgressedInLast(Duration.ofMinutes(5)),
            AlertSeverity.CRITICAL,
            "CDC has not made progress in 5 minutes"
        ));
    }
    
    // Position tracking for different databases
    public interface CapturePosition {
        String serialize();
        static CapturePosition deserialize(String data);
    }
    
    public class MySQLPosition implements CapturePosition {
        private final String binlogFile;
        private final long binlogPosition;
        private final GTIDSet gtidSet;
        
        @Override
        public String serialize() {
            return Json.createObjectBuilder()
                .add("file", binlogFile)
                .add("position", binlogPosition)
                .add("gtid_set", gtidSet.toString())
                .build()
                .toString();
        }
    }
    
    public class PostgreSQLPosition implements CapturePosition {
        private final LSN lsn;
        private final long transactionId;
        
        @Override
        public String serialize() {
            return Json.createObjectBuilder()
                .add("lsn", lsn.toString())
                .add("xid", transactionId)
                .build()
                .toString();
        }
    }
}
```

#### 7. CDC Control API

```java
@RestController
@RequestMapping("/api/cdc")
public class CDCController {
    private final CDCManager cdcManager;
    
    @PostMapping("/sources")
    public CDCSource createSource(@RequestBody CreateSourceRequest request) {
        // Validate configuration
        validateConfiguration(request);
        
        // Create CDC source
        CDCSource source = cdcManager.createSource(
            request.getName(),
            request.getDatabaseType(),
            request.getConnectionConfig(),
            request.getCaptureConfig()
        );
        
        // Start capture
        if (request.isAutoStart()) {
            cdcManager.startCapture(source.getId());
        }
        
        return source;
    }
    
    @GetMapping("/sources/{id}/status")
    public CDCStatus getStatus(@PathVariable String id) {
        CDCAgent agent = cdcManager.getAgent(id);
        
        return new CDCStatus(
            agent.getState(),
            agent.getCurrentPosition(),
            agent.getCaptureMetrics(),
            agent.getLastError()
        );
    }
    
    @PostMapping("/sources/{id}/snapshot")
    public SnapshotJob createSnapshot(@PathVariable String id,
                                     @RequestBody SnapshotRequest request) {
        return cdcManager.createSnapshot(id, request);
    }
    
    @PutMapping("/sources/{id}/position")
    public void seekToPosition(@PathVariable String id,
                               @RequestBody CapturePosition position) {
        cdcManager.seekToPosition(id, position);
    }
}

// CDC Configuration DSL
public class CDCConfigBuilder {
    public CDCConfig build() {
        return new CDCConfig()
            .source(mysql("localhost:3306/mydb")
                .user("cdc_user")
                .password("secret")
                .serverId(1234)
                .gtidMode(true))
            
            .capture(tables("users", "orders", "products")
                .exclude("temp_*")
                .columns("users", List.of("id", "name", "email")))
            
            .filter(where("operation = 'INSERT' OR operation = 'UPDATE'")
                .and("table != 'audit_log'"))
            
            .transform(mask("users.email", "users.phone")
                .rename("old_column", "new_column")
                .addField("capture_time", "now()"))
            
            .sink(kafka("localhost:9092")
                .topic("cdc-${table}")
                .keyField("id")
                .format(Format.AVRO))
            
            .monitoring(metrics(true)
                .alerting(true)
                .lagThreshold(Duration.ofSeconds(30)))
            
            .build();
    }
}
```

### Configuration

```yaml
# cdc-config.yaml
cdc:
  enabled: true
  
  sources:
    - name: mysql-main
      type: mysql
      connection:
        hostname: mysql.example.com
        port: 3306
        database: production
        username: cdc_user
        password: ${CDC_PASSWORD}
      
      capture:
        mode: binlog  # binlog | query
        gtidEnabled: true
        serverId: 5678
        
      tables:
        included: ["users", "orders", "products"]
        excluded: ["temp_*", "backup_*"]
        
    - name: postgres-analytics
      type: postgresql
      connection:
        hostname: postgres.example.com
        port: 5432
        database: analytics
      
      capture:
        mode: logical  # logical | trigger
        plugin: pgoutput
        slotName: kafka_cdc_slot
  
  processing:
    filters:
      - type: table
        include: ["public.*"]
        exclude: ["public.temp_*"]
      
      - type: operation
        include: ["insert", "update", "delete"]
    
    transformations:
      - type: mask
        columns:
          users: ["ssn", "credit_card"]
      
      - type: route
        rules:
          - pattern: "public.(.*)"
            topic: "postgres.public.$1"
  
  snapshot:
    enabled: true
    mode: incremental  # blocking | incremental | parallel
    parallelism: 4
    chunkSize: 10000
    
  monitoring:
    metricsEnabled: true
    healthCheckInterval: 30s
    maxLagSeconds: 60
    
  failover:
    enabled: true
    checkpointInterval: 10s
```

## Drawbacks

1. **Database Load**: CDC adds load to source databases
2. **Storage Overhead**: Stores all changes, not just current state
3. **Complexity**: Another subsystem to manage
4. **Database Specific**: Need adapter per database type
5. **Schema Coupling**: Tightly coupled to database schemas

## Alternatives

### Alternative 1: Kafka Connect + Debezium
Continue using external CDC
- **Pros**: Mature, feature-rich
- **Cons**: Complex setup, operational overhead

### Alternative 2: Database Triggers
Use triggers to capture changes
- **Pros**: Simple for basic cases
- **Cons**: Performance impact, no transaction boundaries

### Alternative 3: Polling
Periodic queries for changes
- **Pros**: Simple implementation
- **Cons**: High latency, missed changes, database load

## Unresolved Questions

1. **Database Support**: Which databases to support initially?
2. **Performance Impact**: Acceptable overhead on source database?
3. **Data Retention**: How long to keep change history?
4. **Initial Snapshot**: Online vs. offline snapshot strategy?
5. **Compatibility**: Support for legacy database versions?

## Implementation Guidance

### Development Phases

#### Phase 1: Core CDC Engine (3 months)
1. MySQL binlog reader
2. Basic change capture
3. Topic mapping

#### Phase 2: Advanced Features (2 months)
1. Schema evolution
2. Transaction boundaries
3. Filtering and transformation

#### Phase 3: Production Readiness (2 months)
1. Monitoring and alerting
2. Failure recovery
3. Performance optimization

## References

- [Debezium Architecture](https://debezium.io/documentation/reference/architecture.html)
- [MySQL Binary Log](https://dev.mysql.com/doc/internals/en/binary-log.html)
- [PostgreSQL Logical Decoding](https://www.postgresql.org/docs/current/logicaldecoding.html)
- [Oracle GoldenGate](https://docs.oracle.com/goldengate/c1230/gg-winux/GGCON/introduction-oracle-goldengate.htm)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 5.5 (MySQL support), Kafka 6.0 (Multi-database)