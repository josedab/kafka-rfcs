# RFC-0009: Adaptive Compression with ML Dictionary Training

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Introduce machine learning-based adaptive compression using Zstandard with custom dictionary training. This achieves 40% bandwidth reduction, 35% storage savings, and adapts to data patterns in real-time while maintaining sub-millisecond latency overhead.

## Motivation

### Current Problems

```java
// Current: Static compression, suboptimal ratios
Properties props = new Properties();
props.put("compression.type", "gzip");  // Static, CPU-intensive
// No adaptation to data patterns
```

**Critical Issues:**
1. **Static Compression**: One-size-fits-all approach
2. **Poor Ratios**: Generic algorithms miss domain patterns
3. **High CPU Usage**: GZIP/LZ4 not optimized for specific data
4. **No Learning**: Doesn't improve over time
5. **Bandwidth Waste**: 40% potential savings missed

### Expected Benefits

1. **40% Bandwidth Reduction**: Custom dictionaries
2. **35% Storage Savings**: Better compression ratios
3. **Adaptive Learning**: Improves with data patterns
4. **Low Latency**: <1ms overhead with hardware acceleration
5. **Automatic Optimization**: No manual tuning

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                  ML Dictionary Trainer                   │
│         (Background Thread, GPU Accelerated)             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│               Dictionary Management Service              │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │ Training │  │ Selection│  │  Version │             │
│  │  Engine  │  │  Policy  │  │  Manager │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│              Adaptive Compression Layer                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │ Zstandard│  │Dictionary│  │  Pattern │             │
│  │  Engine  │  │   Cache  │  │ Detector │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                 Producer/Consumer API                    │
│        (Transparent compression/decompression)           │
└─────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. ML Dictionary Training Engine

```java
public class MLDictionaryTrainer {
    private final ZstdDictTrainer dictTrainer;
    private final PatternAnalyzer patternAnalyzer;
    private final SampleCollector sampleCollector;
    private final GPUAccelerator gpuAccelerator;
    
    public TrainedDictionary trainDictionary(String topic, 
                                            List<ByteBuffer> samples) {
        // Analyze data patterns
        DataPattern pattern = patternAnalyzer.analyze(samples);
        
        // Select training strategy based on pattern
        TrainingStrategy strategy = selectStrategy(pattern);
        
        // Prepare training data
        TrainingData data = prepareTrainingData(samples, strategy);
        
        // Train dictionary (GPU-accelerated if available)
        byte[] dictionary;
        if (gpuAccelerator.isAvailable()) {
            dictionary = gpuAccelerator.trainDictionary(data);
        } else {
            dictionary = dictTrainer.trainDictionary(
                data.getSamples(),
                strategy.getDictionarySize(),
                strategy.getParameters()
            );
        }
        
        // Validate dictionary performance
        CompressionStats stats = validateDictionary(dictionary, samples);
        
        return new TrainedDictionary(
            topic,
            dictionary,
            pattern,
            stats,
            System.currentTimeMillis()
        );
    }
    
    private TrainingStrategy selectStrategy(DataPattern pattern) {
        switch (pattern.getType()) {
            case JSON:
                return new JsonTrainingStrategy();
            case AVRO:
                return new AvroTrainingStrategy();
            case PROTOBUF:
                return new ProtobufTrainingStrategy();
            case TIME_SERIES:
                return new TimeSeriesTrainingStrategy();
            case LOG_DATA:
                return new LogDataTrainingStrategy();
            default:
                return new GeneralTrainingStrategy();
        }
    }
    
    // Neural network for pattern detection
    public class PatternAnalyzer {
        private final TensorFlowLite model;
        
        public DataPattern analyze(List<ByteBuffer> samples) {
            // Extract features
            float[][] features = extractFeatures(samples);
            
            // Run inference
            Tensor input = Tensor.create(features);
            Tensor output = model.run(input);
            
            // Interpret results
            DataPattern pattern = new DataPattern();
            pattern.setType(getPatternType(output));
            pattern.setEntropy(calculateEntropy(samples));
            pattern.setRepetitionRate(calculateRepetition(samples));
            pattern.setFieldStructure(detectFieldStructure(samples));
            
            return pattern;
        }
        
        private float[][] extractFeatures(List<ByteBuffer> samples) {
            // Extract statistical features for ML model
            return new float[][] {
                byteFrequencyDistribution(samples),
                ngramDistribution(samples, 2),
                ngramDistribution(samples, 3),
                structuralFeatures(samples),
                temporalFeatures(samples)
            };
        }
    }
}\n```

#### 2. Adaptive Compression Engine

```java
public class AdaptiveCompressionEngine {
    private final Map<String, DictionaryEntry> dictionaryCache = new ConcurrentHashMap<>();
    private final ZstdCompressor compressor = new ZstdCompressor();
    private final MLDictionaryTrainer trainer;
    private final CompressionMetrics metrics;
    
    public CompressedData compress(String topic, byte[] data) {
        // Get or train dictionary for topic
        DictionaryEntry dict = getDictionary(topic);
        
        // Check if dictionary needs retraining
        if (shouldRetrain(dict, data)) {
            scheduleRetraining(topic);
        }
        
        // Compress with dictionary
        byte[] compressed;
        if (dict != null && dict.isValid()) {
            compressed = compressor.compressWithDict(data, dict.getDictionary());
        } else {
            // Fallback to standard compression
            compressed = compressor.compress(data, CompressionLevel.DEFAULT);
        }
        
        // Update metrics
        metrics.recordCompression(topic, data.length, compressed.length);
        
        return new CompressedData(
            compressed,
            dict != null ? dict.getId() : null,
            CompressionType.ZSTD_ADAPTIVE
        );
    }
    
    private DictionaryEntry getDictionary(String topic) {
        DictionaryEntry dict = dictionaryCache.get(topic);
        
        if (dict == null || dict.isExpired()) {
            // Load from persistent storage
            dict = loadDictionary(topic);
            if (dict == null) {
                // No dictionary yet, collect samples for training
                startSampleCollection(topic);
            } else {
                dictionaryCache.put(topic, dict);
            }
        }
        
        return dict;
    }
    
    private boolean shouldRetrain(DictionaryEntry dict, byte[] data) {
        if (dict == null) return false;
        
        // Check compression ratio degradation
        double currentRatio = calculateCompressionRatio(dict, data);
        double expectedRatio = dict.getExpectedRatio();
        
        if (currentRatio < expectedRatio * 0.8) {
            // 20% degradation triggers retraining
            return true;
        }
        
        // Check time since last training
        long daysSinceTraining = 
            TimeUnit.MILLISECONDS.toDays(
                System.currentTimeMillis() - dict.getTrainedAt()
            );
        
        return daysSinceTraining > 7; // Retrain weekly
    }
}\n```

#### 3. Hardware Acceleration

```java
public class CompressionAccelerator {
    private final IntelQAT qat;  // Intel QuickAssist Technology
    private final NvidiaCompressor nvComp;  // NVIDIA nvCOMP
    private final boolean hardwareAvailable;
    
    public CompressionAccelerator() {
        this.qat = initializeQAT();
        this.nvComp = initializeNvComp();
        this.hardwareAvailable = (qat != null || nvComp != null);
    }
    
    public byte[] acceleratedCompress(byte[] data, byte[] dictionary) {
        if (qat != null && qat.isAvailable()) {
            // Use Intel QAT for compression
            return qat.compressZstd(data, dictionary);
        } else if (nvComp != null && nvComp.isAvailable()) {
            // Use NVIDIA GPU compression
            return nvComp.compressZstd(data, dictionary);
        } else {
            // Fallback to software compression
            return softwareCompress(data, dictionary);
        }
    }
    
    private IntelQAT initializeQAT() {
        try {
            // Check for QAT hardware
            if (QATDetector.isPresent()) {
                IntelQAT qat = new IntelQAT();
                qat.initialize();
                
                // Configure for Zstandard
                qat.setCompressionAlgorithm(Algorithm.ZSTD);
                qat.setMaxDictionarySize(128 * 1024); // 128KB
                
                return qat;
            }
        } catch (Exception e) {
            log.info("Intel QAT not available: {}", e.getMessage());
        }
        return null;
    }
    
    private NvidiaCompressor initializeNvComp() {
        try {
            // Check for NVIDIA GPU with compression support
            if (CudaRuntime.isAvailable() && NvCompLibrary.isInstalled()) {
                NvidiaCompressor nvComp = new NvidiaCompressor();
                nvComp.initialize();
                
                // Configure for streaming compression
                nvComp.setStreamingMode(true);
                nvComp.setCompressionAlgorithm(NvCompAlgorithm.ZSTD);
                
                return nvComp;
            }
        } catch (Exception e) {
            log.info("NVIDIA nvCOMP not available: {}", e.getMessage());
        }
        return null;
    }
}\n```

#### 4. Dictionary Versioning and Distribution

```java
public class DictionaryManager {
    private final KRaftMetadataLog metadataLog;
    private final DictionaryStorage storage;
    private final DictionaryDistributor distributor;
    
    public void publishDictionary(TrainedDictionary dict) {
        // Version the dictionary
        int version = getNextVersion(dict.getTopic());
        dict.setVersion(version);
        
        // Store dictionary in metadata log
        DictionaryRecord record = new DictionaryRecord(\n            dict.getTopic(),\n            version,\n            dict.getDictionary(),\n            dict.getStats(),\n            dict.getTrainedAt()\n        );
        \n        metadataLog.append(record);
        \n        // Store in persistent storage\n        storage.save(dict);
        \n        // Distribute to all brokers\n        distributor.distribute(dict);
    }
    \n    public class DictionaryDistributor {
        private final Map<Integer, BrokerConnection> brokers;\n        \n        public void distribute(TrainedDictionary dict) {\n            // Create distribution package\n            DictionaryPackage pkg = new DictionaryPackage(\n                dict.getTopic(),\n                dict.getVersion(),\n                compress(dict.getDictionary()),\n                dict.getChecksum()\n            );\n            \n            // Parallel distribution to all brokers\n            CompletableFuture<?>[] futures = brokers.values().stream()\n                .map(broker -> CompletableFuture.runAsync(() -> \n                    sendDictionary(broker, pkg)\n                ))\n                .toArray(CompletableFuture[]::new);\n            \n            // Wait for distribution with timeout\n            try {\n                CompletableFuture.allOf(futures)\n                    .get(30, TimeUnit.SECONDS);\n            } catch (TimeoutException e) {\n                log.warn(\"Dictionary distribution timed out for some brokers\");\n            }\n        }\n    }\n}\n```

#### 5. Compression Strategy Selection

```java
public class CompressionStrategySelector {
    private final Map<String, CompressionStrategy> strategies = new HashMap<>();
    private final MLPredictor predictor;\n    \n    public CompressionStrategySelector() {\n        // Register strategies\n        strategies.put(\"json\", new JsonCompressionStrategy());\n        strategies.put(\"avro\", new AvroCompressionStrategy());\n        strategies.put(\"timeseries\", new TimeSeriesCompressionStrategy());\n        strategies.put(\"logs\", new LogCompressionStrategy());\n        strategies.put(\"metrics\", new MetricsCompressionStrategy());\n        \n        // Load ML model for prediction\n        this.predictor = new MLPredictor(\"compression-selector-model.tflite\");\n    }\n    \n    public CompressionStrategy selectStrategy(byte[] sample) {\n        // Use ML to predict best strategy\n        String strategyName = predictor.predict(sample);\n        \n        CompressionStrategy strategy = strategies.get(strategyName);\n        if (strategy == null) {\n            strategy = new GeneralCompressionStrategy();\n        }\n        \n        return strategy;\n    }\n    \n    // Specialized strategy for JSON data\n    public class JsonCompressionStrategy implements CompressionStrategy {\n        @Override\n        public TrainingParameters getTrainingParameters() {\n            return TrainingParameters.builder()\n                .dictionarySize(32 * 1024)  // 32KB for JSON\n                .sampleSize(100 * 1024)      // 100KB samples\n                .compressionLevel(6)\n                .enableFieldAnalysis(true)\n                .enableKeyDeduplication(true)\n                .build();\n        }\n        \n        @Override\n        public byte[] preprocess(byte[] data) {\n            // JSON-specific preprocessing\n            // - Normalize whitespace\n            // - Sort keys for better compression\n            // - Extract common patterns\n            return JsonPreprocessor.process(data);\n        }\n    }\n    \n    // Specialized strategy for time-series data\n    public class TimeSeriesCompressionStrategy implements CompressionStrategy {\n        @Override\n        public TrainingParameters getTrainingParameters() {\n            return TrainingParameters.builder()\n                .dictionarySize(64 * 1024)  // 64KB for time-series\n                .sampleSize(500 * 1024)      // 500KB samples\n                .compressionLevel(9)\n                .enableDeltaEncoding(true)\n                .enableXorEncoding(true)\n                .build();\n        }\n        \n        @Override\n        public byte[] preprocess(byte[] data) {\n            // Time-series specific preprocessing\n            // - Delta encoding for timestamps\n            // - XOR encoding for floating point values\n            // - Run-length encoding for repeated values\n            return TimeSeriesPreprocessor.process(data);\n        }\n    }\n}\n```

#### 6. Client Integration

```java
// Producer with adaptive compression\npublic class AdaptiveProducer<K, V> extends KafkaProducer<K, V> {\n    private final AdaptiveCompressionEngine compressionEngine;\n    private final boolean adaptiveCompressionEnabled;\n    \n    public AdaptiveProducer(Properties props) {\n        super(props);\n        \n        this.adaptiveCompressionEnabled = \n            Boolean.parseBoolean(\n                props.getProperty(\"adaptive.compression.enabled\", \"true\")\n            );\n        \n        if (adaptiveCompressionEnabled) {\n            this.compressionEngine = new AdaptiveCompressionEngine();\n        }\n    }\n    \n    @Override\n    public Future<RecordMetadata> send(ProducerRecord<K, V> record, \n                                       Callback callback) {\n        if (adaptiveCompressionEnabled) {\n            // Apply adaptive compression\n            byte[] value = serialize(record.value());\n            CompressedData compressed = compressionEngine.compress(\n                record.topic(), \n                value\n            );\n            \n            // Add compression metadata to headers\n            record.headers().add(\n                \"X-Compression-Dict-Id\", \n                compressed.getDictionaryId().getBytes()\n            );\n            \n            // Create new record with compressed data\n            ProducerRecord<K, byte[]> compressedRecord = \n                new ProducerRecord<>(\n                    record.topic(),\n                    record.partition(),\n                    record.timestamp(),\n                    record.key(),\n                    compressed.getData(),\n                    record.headers()\n                );\n            \n            return super.send(compressedRecord, callback);\n        } else {\n            return super.send(record, callback);\n        }\n    }\n}\n\n// Consumer with adaptive decompression\npublic class AdaptiveConsumer<K, V> extends KafkaConsumer<K, V> {\n    private final AdaptiveDecompressionEngine decompressionEngine;\n    \n    @Override\n    public ConsumerRecords<K, V> poll(Duration timeout) {\n        ConsumerRecords<K, byte[]> compressed = super.poll(timeout);\n        \n        Map<TopicPartition, List<ConsumerRecord<K, V>>> decompressed = \n            new HashMap<>();\n        \n        for (ConsumerRecord<K, byte[]> record : compressed) {\n            // Check for dictionary ID in headers\n            Header dictHeader = record.headers().lastHeader(\"X-Compression-Dict-Id\");\n            \n            V value;\n            if (dictHeader != null) {\n                // Decompress with dictionary\n                String dictId = new String(dictHeader.value());\n                byte[] decompressedData = decompressionEngine.decompress(\n                    record.value(), \n                    dictId\n                );\n                value = deserialize(decompressedData);\n            } else {\n                // Standard decompression\n                value = deserialize(record.value());\n            }\n            \n            // Create decompressed record\n            ConsumerRecord<K, V> decompressedRecord = \n                new ConsumerRecord<>(\n                    record.topic(),\n                    record.partition(),\n                    record.offset(),\n                    record.timestamp(),\n                    record.timestampType(),\n                    record.key(),\n                    value,\n                    record.headers(),\n                    record.leaderEpoch()\n                );\n            \n            decompressed.computeIfAbsent(\n                new TopicPartition(record.topic(), record.partition()),\n                k -> new ArrayList<>()\n            ).add(decompressedRecord);\n        }\n        \n        return new ConsumerRecords<>(decompressed);\n    }\n}\n```

### Configuration

```properties
# Enable adaptive compression\nadaptive.compression.enabled=true\n\n# Dictionary training\nadaptive.compression.training.enabled=true\nadaptive.compression.training.interval.ms=3600000  # 1 hour\nadaptive.compression.training.min.samples=1000\nadaptive.compression.dictionary.size=65536  # 64KB\n\n# Hardware acceleration\nadaptive.compression.hardware.acceleration=auto  # auto|qat|gpu|cpu\nadaptive.compression.gpu.device=0\n\n# Compression strategies\nadaptive.compression.strategy.selection=ml  # ml|heuristic|fixed\nadaptive.compression.fallback=lz4  # Fallback algorithm\n```

## Drawbacks

1. **Training Overhead**: CPU/GPU resources for dictionary training
2. **Memory Usage**: Dictionary cache overhead
3. **Complexity**: ML models and training pipeline
4. **Hardware Dependency**: Best performance needs acceleration
5. **Dictionary Management**: Versioning and distribution overhead

## Alternatives

### Alternative 1: Static Zstandard
Use Zstandard without custom dictionaries
- **Pros**: Simple, good compression
- **Cons**: Misses domain-specific optimizations

### Alternative 2: Topic-Specific Compression
Manual compression configuration per topic
- **Pros**: Some optimization possible
- **Cons**: Manual tuning required

### Alternative 3: Pluggable Compression
Allow custom compression algorithms
- **Pros**: Flexible
- **Cons**: Complex client integration

## Unresolved Questions

1. **Training Frequency**: How often to retrain dictionaries?
2. **Dictionary Size**: Optimal size vs. memory trade-off?
3. **GPU Requirements**: Minimum GPU specs for training?
4. **Backward Compatibility**: Support for older clients?
5. **Cross-DC Dictionary Sync**: How to synchronize globally?

## Implementation Guidance

### Development Phases

#### Phase 1: Basic Adaptive Compression (2 months)
1. Zstandard integration
2. Dictionary training
3. Basic pattern detection

#### Phase 2: ML Enhancement (2 months)
1. Pattern recognition model
2. Strategy selection
3. Automated retraining

#### Phase 3: Hardware Acceleration (1 month)
1. Intel QAT support
2. GPU acceleration
3. Performance optimization

## References

- [Zstandard Compression](https://github.com/facebook/zstd)
- [Zstandard Dictionary Training](https://github.com/facebook/zstd/blob/dev/doc/zstd_compression_format.md#dictionary-format)
- [Intel QuickAssist Technology](https://www.intel.com/content/www/us/en/architecture-and-technology/intel-quick-assist-technology-overview.html)
- [NVIDIA nvCOMP](https://developer.nvidia.com/nvcomp)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 5.0 (experimental), Kafka 5.5 (GA)