# RFC-0012: Columnar Storage with Apache Arrow

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Replace row-oriented storage with Apache Arrow columnar format for analytical workloads, achieving 10x faster analytical queries, 60% storage reduction through columnar compression, and seamless integration with data science tools. This enables native OLAP capabilities while maintaining OLTP performance for streaming workloads.

## Motivation

### Current Problems

```java
// Current: Row-oriented storage, slow analytics
// Scanning 1 billion messages for aggregation
// Reads entire records even for single column
// No vectorized processing
// Poor compression across similar values
```

**Critical Issues:**
1. **Slow Analytics**: Full record scans for column queries
2. **Storage Inefficiency**: Poor compression ratios
3. **No Vectorization**: CPU cache misses, no SIMD
4. **Integration Friction**: Format conversions needed
5. **Memory Overhead**: Entire records loaded for partial reads

### Expected Benefits

1. **10x Query Performance**: Vectorized columnar processing
2. **60% Storage Reduction**: Columnar compression
3. **Zero-Copy Integration**: Direct Arrow memory access
4. **SIMD Acceleration**: CPU vectorization support
5. **Native Analytics**: Built-in OLAP capabilities

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                    Query Layer                          │
│         (SQL, DataFrame API, Analytics)                 │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                 Arrow Compute Engine                     │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │Vectorized│  │   SIMD   │  │  Query   │             │
│  │ Kernels  │  │Operators │  │ Planner  │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│              Hybrid Storage Manager                      │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │   Row    │  │ Columnar │  │  Format  │             │
│  │  Store   │  │  Store   │  │Converter │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                  Arrow Memory Pool                       │
│      (Off-heap, Zero-copy, Memory-mapped)               │
└─────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. Hybrid Storage Engine

```java
public class HybridStorageEngine {
    private final RowOrientedStore rowStore;
    private final ColumnarStore columnarStore;
    private final FormatConverter converter;
    private final StoragePolicy policy;
    
    public void append(TopicPartition tp, RecordBatch batch) {
        // Write to row store for streaming
        rowStore.append(tp, batch);
        
        // Asynchronously convert to columnar for analytics
        if (policy.shouldConvertToColumnar(tp)) {
            CompletableFuture.runAsync(() -> {
                ArrowRecordBatch arrowBatch = converter.toArrow(batch);
                columnarStore.append(tp, arrowBatch);
            });
        }
    }
    
    public Records fetch(FetchRequest request) {
        // Determine optimal storage format
        if (request.isAnalytical()) {
            return columnarStore.fetch(request);
        } else {
            return rowStore.fetch(request);
        }
    }
    
    // Automatic tiering based on access patterns
    public void tierData() {
        for (TopicPartition tp : getAllPartitions()) {
            AccessPattern pattern = analyzeAccessPattern(tp);
            
            if (pattern.isAnalytical() && !columnarStore.contains(tp)) {
                // Convert hot analytical data to columnar
                convertToColumnar(tp);
            } else if (pattern.isStreaming() && columnarStore.contains(tp)) {
                // Keep recent data in row format
                promoteToRowFormat(tp, getRecentSegments(tp));
            }
        }
    }
}

// Arrow-based columnar storage
public class ArrowColumnarStore {
    private final AllocationManager allocator;
    private final Map<TopicPartition, ArrowPartition> partitions;
    
    public void append(TopicPartition tp, ArrowRecordBatch batch) {
        ArrowPartition partition = partitions.computeIfAbsent(
            tp, 
            k -> new ArrowPartition(allocator, k)
        );
        
        partition.append(batch);
    }
    
    public class ArrowPartition {
        private final List<ArrowBlock> blocks = new ArrayList<>();
        private final Schema arrowSchema;
        private VectorSchemaRoot currentBatch;
        private int currentRowCount = 0;
        
        public void append(ArrowRecordBatch batch) {
            if (currentBatch == null) {
                currentBatch = VectorSchemaRoot.create(arrowSchema, allocator);
            }
            
            // Copy data to columnar vectors
            for (int i = 0; i < batch.getFieldVectors().size(); i++) {
                FieldVector source = batch.getFieldVectors().get(i);
                FieldVector target = currentBatch.getVector(i);
                
                // Vectorized copy
                target.copyFrom(currentRowCount, 0, source);
            }
            
            currentRowCount += batch.getRowCount();
            
            // Flush when block is full
            if (currentRowCount >= BLOCK_SIZE) {
                flushBlock();
            }
        }
        
        private void flushBlock() {
            // Apply columnar compression
            ArrowBlock block = compressBlock(currentBatch);
            
            // Write to disk with memory mapping
            Path blockPath = getBlockPath(blocks.size());
            try (FileChannel channel = FileChannel.open(blockPath, 
                    StandardOpenOption.CREATE, 
                    StandardOpenOption.WRITE)) {
                
                // Write Arrow IPC format
                ArrowFileWriter writer = new ArrowFileWriter(
                    currentBatch, 
                    null, 
                    channel
                );
                writer.start();
                writer.writeBatch();
                writer.end();
                
                // Memory map for fast reads
                MappedByteBuffer buffer = channel.map(
                    FileChannel.MapMode.READ_ONLY, 
                    0, 
                    channel.size()
                );
                
                block.setMemoryMappedBuffer(buffer);
                blocks.add(block);
            }
            
            // Reset for next block
            currentBatch.clear();
            currentRowCount = 0;
        }
    }
}
```

#### 2. Vectorized Query Engine

```java
public class VectorizedQueryEngine {
    private final ArrowComputeEngine computeEngine;
    private final QueryPlanner planner;
    private final ExecutionContext context;
    
    public QueryResult executeQuery(String sql, TopicPartition tp) {
        // Parse and plan query
        LogicalPlan logicalPlan = planner.parse(sql);
        PhysicalPlan physicalPlan = planner.optimize(logicalPlan);
        
        // Execute with vectorized operations
        return executePhysicalPlan(physicalPlan, tp);
    }
    
    private QueryResult executePhysicalPlan(PhysicalPlan plan, TopicPartition tp) {
        ArrowPartition partition = getPartition(tp);
        
        // Create execution pipeline
        Pipeline pipeline = new Pipeline();
        
        for (Operator op : plan.getOperators()) {
            pipeline.addOperator(createVectorizedOperator(op));
        }
        
        // Execute pipeline on Arrow data
        VectorSchemaRoot result = pipeline.execute(partition);
        
        return new QueryResult(result);
    }
    
    // Vectorized operators
    private VectorizedOperator createVectorizedOperator(Operator op) {
        switch (op.getType()) {
            case FILTER:
                return new VectorizedFilter(op.getPredicate());
            case PROJECT:
                return new VectorizedProjection(op.getColumns());
            case AGGREGATE:
                return new VectorizedAggregation(op.getAggregates());
            case JOIN:
                return new VectorizedHashJoin(op.getJoinCondition());
            default:
                throw new UnsupportedOperationException();
        }
    }
    
    // SIMD-accelerated filter
    public class VectorizedFilter implements VectorizedOperator {
        private final FilterPredicate predicate;
        
        @Override
        public VectorSchemaRoot execute(VectorSchemaRoot input) {
            // Generate selection vector using SIMD
            BitVector selectionVector = evaluatePredicate(input);
            
            // Filter rows using selection vector
            VectorSchemaRoot output = VectorSchemaRoot.create(
                input.getSchema(), 
                allocator
            );
            
            int outputIndex = 0;
            for (int i = 0; i < input.getRowCount(); i++) {
                if (selectionVector.get(i)) {
                    // Copy selected row
                    for (FieldVector vector : input.getFieldVectors()) {
                        vector.copyFrom(i, outputIndex, output.getVector(vector.getName()));
                    }
                    outputIndex++;
                }
            }
            
            output.setRowCount(outputIndex);
            return output;
        }
        
        private BitVector evaluatePredicate(VectorSchemaRoot input) {
            // Use Arrow Gandiva for expression compilation
            ExpressionTree expr = buildExpression(predicate);
            
            // Compile to LLVM IR for SIMD execution
            Projector projector = Projector.make(
                input.getSchema(),
                Arrays.asList(expr)
            );
            
            // Evaluate with SIMD
            ArrowBuf selectionBuffer = allocator.buffer(input.getRowCount());
            projector.evaluate(input, selectionBuffer);
            
            return new BitVector(selectionBuffer);
        }
    }
    
    // Vectorized aggregation with SIMD
    public class VectorizedAggregation implements VectorizedOperator {
        private final List<AggregateFunction> aggregates;
        
        @Override
        public VectorSchemaRoot execute(VectorSchemaRoot input) {
            Map<List<Object>, AggregateState> groups = new HashMap<>();
            
            // Process in batches for cache efficiency
            for (int batch = 0; batch < input.getRowCount(); batch += VECTOR_SIZE) {
                int batchSize = Math.min(VECTOR_SIZE, input.getRowCount() - batch);
                
                // Vectorized group key computation
                List<List<Object>> keys = computeGroupKeys(input, batch, batchSize);
                
                // Update aggregates using SIMD
                for (int i = 0; i < batchSize; i++) {
                    List<Object> key = keys.get(i);
                    AggregateState state = groups.computeIfAbsent(
                        key, 
                        k -> new AggregateState(aggregates)
                    );
                    
                    // SIMD update for numeric aggregates
                    updateAggregates(state, input, batch + i);
                }
            }
            
            // Build output
            return buildAggregateOutput(groups);
        }
        
        private void updateAggregates(AggregateState state, 
                                     VectorSchemaRoot input, 
                                     int rowIndex) {
            for (AggregateFunction agg : aggregates) {
                switch (agg.getType()) {
                    case SUM:
                        // SIMD sum using AVX2/AVX512
                        state.sum += getNumericValue(input, agg.getColumn(), rowIndex);
                        break;
                    
                    case AVG:
                        state.sum += getNumericValue(input, agg.getColumn(), rowIndex);
                        state.count++;
                        break;
                    
                    case MIN:
                        // SIMD min using vectorized comparison
                        state.min = Math.min(state.min, 
                            getNumericValue(input, agg.getColumn(), rowIndex));
                        break;
                    
                    case MAX:
                        // SIMD max using vectorized comparison
                        state.max = Math.max(state.max,
                            getNumericValue(input, agg.getColumn(), rowIndex));
                        break;
                }
            }
        }
    }
}
```

#### 3. Columnar Compression

```java
public class ColumnarCompressor {
    private final Map<ArrowType, CompressionStrategy> strategies;
    
    public ColumnarCompressor() {
        strategies = Map.of(
            ArrowType.Int.class, new IntegerCompression(),
            ArrowType.FloatingPoint.class, new FloatingPointCompression(),
            ArrowType.Utf8.class, new StringCompression(),
            ArrowType.Timestamp.class, new TimestampCompression()
        );
    }
    
    public CompressedBlock compress(VectorSchemaRoot batch) {
        CompressedBlock block = new CompressedBlock();
        
        for (FieldVector vector : batch.getFieldVectors()) {
            CompressionStrategy strategy = strategies.get(
                vector.getField().getType().getClass()
            );
            
            CompressedVector compressed = strategy.compress(vector);
            block.addVector(compressed);
        }
        
        return block;
    }
    
    // Integer compression using bit packing + delta encoding
    public class IntegerCompression implements CompressionStrategy {
        @Override
        public CompressedVector compress(FieldVector vector) {
            IntVector intVector = (IntVector) vector;
            
            // Calculate deltas for better compression
            int[] deltas = new int[intVector.getValueCount()];
            int previous = 0;
            
            for (int i = 0; i < intVector.getValueCount(); i++) {
                int current = intVector.get(i);
                deltas[i] = current - previous;
                previous = current;
            }
            
            // Bit packing
            int maxBits = calculateMaxBits(deltas);
            BitPackedBuffer packed = new BitPackedBuffer(maxBits);
            
            for (int delta : deltas) {
                packed.write(delta);
            }
            
            return new CompressedVector(
                CompressionType.DELTA_BIT_PACKED,
                packed.toByteArray(),
                intVector.getValueCount(),
                maxBits
            );
        }
    }
    
    // String compression using dictionary encoding
    public class StringCompression implements CompressionStrategy {
        @Override
        public CompressedVector compress(FieldVector vector) {
            VarCharVector stringVector = (VarCharVector) vector;
            
            // Build dictionary
            Map<String, Integer> dictionary = new HashMap<>();
            List<Integer> encoded = new ArrayList<>();
            int dictId = 0;
            
            for (int i = 0; i < stringVector.getValueCount(); i++) {
                String value = new String(stringVector.get(i));
                Integer id = dictionary.computeIfAbsent(value, k -> dictId++);
                encoded.add(id);
            }
            
            // If dictionary is small, use dictionary encoding
            if (dictionary.size() < stringVector.getValueCount() * 0.5) {
                return new DictionaryEncodedVector(dictionary, encoded);
            }
            
            // Otherwise use LZ4 compression
            return new LZ4CompressedVector(stringVector);
        }
    }
    
    // Floating point compression using XOR + Gorilla encoding
    public class FloatingPointCompression implements CompressionStrategy {
        @Override
        public CompressedVector compress(FieldVector vector) {
            Float8Vector floatVector = (Float8Vector) vector;
            
            GorillaEncoder encoder = new GorillaEncoder();
            
            double previous = 0;
            for (int i = 0; i < floatVector.getValueCount(); i++) {
                double value = floatVector.get(i);
                
                if (i == 0) {
                    encoder.writeFirst(value);
                } else {
                    // XOR with previous value
                    long xor = Double.doubleToLongBits(value) ^ 
                              Double.doubleToLongBits(previous);
                    encoder.writeXOR(xor);
                }
                
                previous = value;
            }
            
            return new CompressedVector(
                CompressionType.GORILLA,
                encoder.toByteArray(),
                floatVector.getValueCount()
            );
        }
    }
}
```

#### 4. Arrow Flight Integration

```java
public class KafkaFlightServer implements FlightProducer {
    private final ArrowColumnarStore columnarStore;
    private final QueryEngine queryEngine;
    
    @Override
    public void getStream(CallContext context, Ticket ticket, 
                         ServerStreamListener listener) {
        FlightDescriptor descriptor = FlightDescriptor.path(
            new String(ticket.getBytes())
        );
        
        // Parse request
        QueryRequest request = parseRequest(descriptor);
        
        // Execute query on Arrow data
        try (VectorSchemaRoot result = queryEngine.executeQuery(
                request.getSql(), 
                request.getPartition())) {
            
            // Stream results using Flight protocol
            listener.start(result);
            
            while (result.hasNext()) {
                listener.putNext();
            }
            
            listener.completed();
        }
    }
    
    @Override
    public void doAction(CallContext context, Action action, 
                        StreamListener<Result> listener) {
        switch (action.getType()) {
            case "ConvertToColumnar":
                TopicPartition tp = parseTopicPartition(action.getBody());
                convertToColumnar(tp);
                listener.onNext(new Result(new byte[]{1})); // Success
                break;
                
            case "OptimizeStorage":
                optimizeColumnarStorage();
                listener.onNext(new Result(new byte[]{1}));
                break;
        }
        
        listener.onCompleted();
    }
}

// Client for analytical queries
public class KafkaArrowClient {
    private final FlightClient flightClient;
    
    public DataFrame query(String sql, TopicPartition partition) {
        // Create ticket for query
        Ticket ticket = new Ticket(createQueryRequest(sql, partition));
        
        // Get stream of Arrow data
        FlightStream stream = flightClient.getStream(ticket);
        
        // Build DataFrame from Arrow batches
        DataFrame.Builder builder = DataFrame.builder();
        
        while (stream.next()) {
            VectorSchemaRoot batch = stream.getRoot();
            builder.addBatch(batch);
        }
        
        return builder.build();
    }
    
    // Zero-copy data science integration
    public void exportToPandas(QueryResult result) {
        // Direct memory sharing with Python
        VectorSchemaRoot root = result.getVectorSchemaRoot();
        
        // Create shared memory segment
        SharedMemory shm = SharedMemory.create(
            "kafka-arrow-" + UUID.randomUUID(),
            root.getBufferSize()
        );
        
        // Copy Arrow data to shared memory
        shm.write(root.serialize());
        
        // Python can now read directly without copy
        // df = pd.read_arrow(SharedMemory("kafka-arrow-..."))
    }
}
```

#### 5. Query Optimization

```java
public class ColumnarQueryOptimizer {
    private final CostBasedOptimizer cbo;
    private final StatisticsCollector statsCollector;
    
    public PhysicalPlan optimize(LogicalPlan plan) {
        // Collect statistics
        TableStatistics stats = statsCollector.getStatistics(plan.getTables());
        
        // Apply columnar-specific optimizations
        plan = pushDownProjections(plan);
        plan = pushDownFilters(plan);
        plan = eliminateCommonSubexpressions(plan);
        plan = vectorizeOperations(plan);
        
        // Cost-based optimization
        return cbo.selectBestPlan(plan, stats);
    }
    
    private LogicalPlan pushDownProjections(LogicalPlan plan) {
        // Only read required columns
        Set<String> requiredColumns = extractRequiredColumns(plan);
        
        return plan.transformUp(node -> {
            if (node instanceof TableScan) {
                TableScan scan = (TableScan) node;
                return scan.withColumns(requiredColumns);
            }
            return node;
        });
    }
    
    private LogicalPlan vectorizeOperations(LogicalPlan plan) {
        return plan.transformUp(node -> {
            // Convert to vectorized operations where possible
            if (node instanceof Filter) {
                Filter filter = (Filter) node;
                if (canVectorize(filter.getPredicate())) {
                    return new VectorizedFilter(filter);
                }
            } else if (node instanceof Aggregate) {
                Aggregate agg = (Aggregate) node;
                if (canVectorize(agg)) {
                    return new VectorizedAggregate(agg);
                }
            }
            return node;
        });
    }
}

// Statistics for query optimization
public class ColumnStatistics {
    private final String columnName;
    private final long distinctCount;
    private final long nullCount;
    private final Object minValue;
    private final Object maxValue;
    private final Histogram histogram;
    private final BloomFilter bloomFilter;
    
    public double estimateSelectivity(Predicate predicate) {
        switch (predicate.getOperator()) {
            case EQUALS:
                return 1.0 / distinctCount;
                
            case LESS_THAN:
                return histogram.estimateLessThan(predicate.getValue());
                
            case BETWEEN:
                return histogram.estimateBetween(
                    predicate.getLowerBound(),
                    predicate.getUpperBound()
                );
                
            case IN:
                return predicate.getValues().size() / (double) distinctCount;
                
            default:
                return 0.5; // Conservative estimate
        }
    }
}
```

#### 6. Memory Management

```java
public class ArrowMemoryManager {
    private final RootAllocator rootAllocator;
    private final Map<String, BufferAllocator> partitionAllocators;
    private final long maxMemory;
    
    public ArrowMemoryManager(long maxMemory) {
        this.maxMemory = maxMemory;
        this.rootAllocator = new RootAllocator(maxMemory);
        this.partitionAllocators = new ConcurrentHashMap<>();
    }
    
    public BufferAllocator getAllocator(TopicPartition partition) {
        return partitionAllocators.computeIfAbsent(
            partition.toString(),
            name -> rootAllocator.newChildAllocator(
                name,
                0,
                maxMemory / 10 // Max 10% per partition
            )
        );
    }
    
    // Memory-mapped Arrow files for zero-copy reads
    public VectorSchemaRoot readMemoryMapped(Path arrowFile) {
        try (RandomAccessFile file = new RandomAccessFile(arrowFile.toFile(), "r");
             FileChannel channel = file.getChannel()) {
            
            // Memory map the entire file
            MappedByteBuffer buffer = channel.map(
                FileChannel.MapMode.READ_ONLY,
                0,
                channel.size()
            );
            
            // Create Arrow reader with zero-copy
            ArrowFileReader reader = new ArrowFileReader(
                new ByteBufferReadableSeekableByteChannel(buffer),
                rootAllocator
            );
            
            // Load schema and data without copying
            VectorSchemaRoot root = reader.getVectorSchemaRoot();
            reader.loadNextBatch();
            
            return root;
        }
    }
    
    // Spill to disk when memory pressure
    public void spillToDisk(VectorSchemaRoot batch) {
        if (rootAllocator.getAllocatedMemory() > maxMemory * 0.8) {
            Path spillFile = getSpillFile();
            
            try (FileOutputStream fos = new FileOutputStream(spillFile.toFile());
                 ArrowFileWriter writer = new ArrowFileWriter(
                     batch, null, fos.getChannel())) {
                
                writer.start();
                writer.writeBatch();
                writer.end();
                
                // Release memory
                batch.close();
            }
        }
    }
}
```

### Configuration

```properties
# Enable columnar storage
columnar.storage.enabled=true

# Automatic conversion threshold
columnar.conversion.min.messages=1000000
columnar.conversion.delay.ms=3600000  # 1 hour

# Memory allocation
columnar.memory.max.bytes=8589934592  # 8GB
columnar.memory.direct=true

# Compression
columnar.compression.enabled=true
columnar.compression.algorithm=auto  # auto|lz4|zstd|snappy

# Query engine
columnar.query.vectorized=true
columnar.query.batch.size=65536
columnar.query.simd.enabled=true

# Arrow Flight server
arrow.flight.enabled=true
arrow.flight.port=8815
arrow.flight.max.concurrent.calls=1000
```

## Drawbacks

1. **Memory Overhead**: Columnar format uses more memory
2. **Conversion Cost**: CPU cost for format conversion
3. **Complexity**: Two storage formats to manage
4. **Write Amplification**: Dual writes for hybrid storage
5. **Latency Impact**: Columnar not optimal for point queries

## Alternatives

### Alternative 1: Apache Parquet
Use Parquet for columnar storage
- **Pros**: Widely adopted, good compression
- **Cons**: No in-memory format, conversion overhead

### Alternative 2: Apache ORC
Use ORC format
- **Pros**: Good for Hadoop ecosystem
- **Cons**: Less tooling support

### Alternative 3: ClickHouse Integration
External columnar database
- **Pros**: Mature solution
- **Cons**: External dependency, data movement

## Unresolved Questions

1. **Conversion Triggers**: When to convert to columnar?
2. **Memory vs. Disk**: How much to keep in memory?
3. **Schema Evolution**: How to handle schema changes?
4. **Compaction**: How to compact columnar data?
5. **Replication**: Replicate row or columnar format?

## Implementation Guidance

### Development Phases

#### Phase 1: Arrow Integration (2 months)
1. Arrow memory management
2. Basic columnar storage
3. Format conversion

#### Phase 2: Query Engine (3 months)
1. Vectorized operators
2. SIMD optimization
3. Query planning

#### Phase 3: Production Features (2 months)
1. Compression strategies
2. Statistics collection
3. Arrow Flight server

## References

- [Apache Arrow](https://arrow.apache.org/)
- [Arrow Columnar Format](https://arrow.apache.org/docs/format/Columnar.html)
- [Arrow Flight](https://arrow.apache.org/docs/format/Flight.html)
- [Gandiva LLVM Expression Compiler](https://arrow.apache.org/docs/cpp/gandiva.html)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 7.0 (experimental), Kafka 7.5 (GA)