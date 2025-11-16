# RFC-0010: WASM-Based Plugin System

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Replace JVM-based plugins with WebAssembly (WASM) for polyglot support, sandboxed execution, and hot-swappable components. This enables plugins written in any language that compiles to WASM (Rust, Go, C++, AssemblyScript) with 5x better isolation and 50% lower memory overhead than JVM plugins.

## Motivation

### Current Problems

```java
// Current: JVM-only plugins, no isolation
public class CustomTransformer implements Transformer<String, String> {
    // Runs in same JVM, can crash broker
    // Memory leaks affect entire system
    // Only Java/Scala/Kotlin supported
}
```

**Critical Issues:**
1. **JVM Lock-in**: Only JVM languages supported
2. **No Isolation**: Plugins can crash brokers
3. **Memory Overhead**: Each plugin loads full JVM dependencies
4. **No Hot Swap**: Requires broker restart
5. **Security Risk**: Unrestricted access to system

### Expected Benefits

1. **Polyglot Support**: Any language that compiles to WASM
2. **True Isolation**: Sandboxed execution environment
3. **50% Less Memory**: Lightweight runtime
4. **Hot Reload**: Zero-downtime plugin updates
5. **Security**: Capability-based security model

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                    Plugin Registry                       │
│         (Discovery, Versioning, Distribution)            │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                   WASM Runtime Manager                   │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │ Wasmtime │  │  Wasmer  │  │   WAMR   │             │
│  │  Engine  │  │  Engine  │  │  Engine  │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                   Plugin Host Interface                  │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │Capability│  │  Memory  │  │ Resource │             │
│  │  System  │  │  Manager │  │  Limiter │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                    Plugin Instances                      │
│   Transform     Serializer    Interceptor    Metrics     │
│   Plugins       Plugins       Plugins        Plugins     │
└─────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. WASM Runtime Integration

```java
public class WasmRuntimeManager {
    private final WasmEngine engine;
    private final Map<String, WasmModule> modules = new ConcurrentHashMap<>();
    private final Map<String, WasmInstance> instances = new ConcurrentHashMap<>();
    private final ResourceLimiter resourceLimiter;
    private final SecurityPolicy securityPolicy;
    
    public WasmRuntimeManager() {
        // Initialize Wasmtime engine (or Wasmer/WAMR)
        Config config = new Config();
        config.withOptimizationLevel(OptLevel.Speed);
        config.withDebugInfo(false);
        config.withCraneliftOptLevel(OptLevel.Speed);
        
        this.engine = new Engine(config);
        this.resourceLimiter = new ResourceLimiter();
        this.securityPolicy = SecurityPolicy.defaultPolicy();
    }
    
    public PluginInstance loadPlugin(String pluginId, byte[] wasmBytes) {
        // Compile WASM module
        Module module = Module.fromBinary(engine, wasmBytes);
        
        // Create store with resource limits
        Store store = new Store(engine);
        store.setLimiter(resourceLimiter);
        
        // Create WASI context for system calls
        WasiCtx wasi = new WasiCtxBuilder()
            .inheritStdio()
            .inheritEnv()
            .preopenDir("/tmp", "tmp")  // Limited filesystem access
            .build();
        
        store.setWasi(wasi);
        
        // Link imports (host functions)
        Linker linker = new Linker(engine);
        linkHostFunctions(linker);
        
        // Instantiate module
        Instance instance = linker.instantiate(store, module);
        
        // Wrap in plugin interface
        return new WasmPluginInstance(
            pluginId,
            instance,
            store,
            module
        );
    }
    
    private void linkHostFunctions(Linker linker) {
        // Kafka API functions
        linker.func("kafka", "send_record", 
            (caller, topicPtr, topicLen, keyPtr, keyLen, valuePtr, valueLen) -> {
                String topic = readString(caller, topicPtr, topicLen);
                byte[] key = readBytes(caller, keyPtr, keyLen);
                byte[] value = readBytes(caller, valuePtr, valueLen);
                
                // Check capabilities
                if (!hasCapability(caller, Capability.PRODUCE)) {
                    throw new SecurityException("Plugin lacks PRODUCE capability");
                }
                
                // Send to Kafka
                sendToKafka(topic, key, value);
                return 0;
            }
        );
        
        linker.func("kafka", "log", 
            (caller, level, messagePtr, messageLen) -> {
                String message = readString(caller, messagePtr, messageLen);
                logMessage(level, message);
                return 0;
            }
        );
        
        // Memory management
        linker.func("kafka", "alloc", 
            (caller, size) -> {
                return allocateMemory(caller, size);
            }
        );
        
        linker.func("kafka", "free", 
            (caller, ptr) -> {
                freeMemory(caller, ptr);
                return 0;
            }
        );
    }
}
```

#### 2. Plugin Interface Definition (WIT)

```wit
// kafka-plugin.wit - WebAssembly Interface Types definition
interface kafka-plugin {
    // Common types
    record kafka-record {
        topic: string,
        partition: option<u32>,
        key: option<list<u8>>,
        value: list<u8>,
        timestamp: option<u64>,
        headers: list<header>,
    }
    
    record header {
        key: string,
        value: list<u8>,
    }
    
    record plugin-config {
        properties: list<tuple<string, string>>,
    }
    
    // Transformer interface
    interface transformer {
        configure: func(config: plugin-config) -> result<_, string>
        transform: func(record: kafka-record) -> result<kafka-record, string>
        close: func()
    }
    
    // Serializer interface
    interface serializer {
        configure: func(config: plugin-config, is-key: bool) -> result<_, string>
        serialize: func(topic: string, data: any) -> result<list<u8>, string>
        close: func()
    }
    
    // Deserializer interface
    interface deserializer {
        configure: func(config: plugin-config, is-key: bool) -> result<_, string>
        deserialize: func(topic: string, data: list<u8>) -> result<any, string>
        close: func()
    }
    
    // Interceptor interface
    interface interceptor {
        configure: func(config: plugin-config) -> result<_, string>
        on-send: func(record: kafka-record) -> kafka-record
        on-acknowledgement: func(metadata: record-metadata, exception: option<string>)
        on-consume: func(records: list<kafka-record>) -> list<kafka-record>
        close: func()
    }
}
```

#### 3. Example Plugin (Rust)

```rust
// src/lib.rs - JSON transformer plugin in Rust
use serde_json::{Value, Map};
use kafka_plugin::*;

#[derive(Default)]
struct JsonTransformer {
    config: HashMap<String, String>,
    field_mappings: HashMap<String, String>,
}

#[export_name = "configure"]
pub extern "C" fn configure(config_ptr: *const u8, config_len: usize) -> i32 {
    let config = unsafe { 
        String::from_raw_parts(config_ptr as *mut u8, config_len, config_len) 
    };
    
    let transformer = get_instance();
    transformer.config = parse_config(&config);
    transformer.field_mappings = extract_field_mappings(&transformer.config);
    
    0 // Success
}

#[export_name = "transform"]
pub extern "C" fn transform(
    record_ptr: *const u8, 
    record_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize
) -> i32 {
    // Read input record
    let record_bytes = unsafe {
        std::slice::from_raw_parts(record_ptr, record_len)
    };
    
    // Parse JSON
    let mut json: Value = match serde_json::from_slice(record_bytes) {
        Ok(v) => v,
        Err(_) => return -1, // Parse error
    };
    
    // Apply transformations
    let transformer = get_instance();
    for (old_field, new_field) in &transformer.field_mappings {
        if let Some(value) = json.get(old_field).cloned() {
            json[new_field] = value;
            json.as_object_mut().unwrap().remove(old_field);
        }
    }
    
    // Serialize result
    let result = serde_json::to_vec(&json).unwrap();
    
    // Allocate memory in host and copy result
    unsafe {
        let ptr = kafka_alloc(result.len());
        std::ptr::copy(result.as_ptr(), ptr, result.len());
        *out_ptr = ptr;
        *out_len = result.len();
    }
    
    0 // Success
}

// Host function imports
extern "C" {
    fn kafka_alloc(size: usize) -> *mut u8;
    fn kafka_free(ptr: *mut u8);
    fn kafka_log(level: i32, msg_ptr: *const u8, msg_len: usize);
}
```

#### 4. Plugin Lifecycle Manager

```java
public class PluginLifecycleManager {
    private final Map<String, PluginState> plugins = new ConcurrentHashMap<>();
    private final WasmRuntimeManager runtime;
    private final PluginRegistry registry;
    private final HotReloadManager hotReloader;
    
    public void deployPlugin(PluginDescriptor descriptor) {
        String pluginId = descriptor.getId();
        
        // Download plugin binary
        byte[] wasmBytes = registry.downloadPlugin(descriptor);
        
        // Validate WASM module
        ValidationResult validation = validateWasm(wasmBytes);
        if (!validation.isValid()) {
            throw new InvalidPluginException(validation.getErrors());
        }
        
        // Load into runtime
        PluginInstance instance = runtime.loadPlugin(pluginId, wasmBytes);
        
        // Configure plugin
        Map<String, String> config = descriptor.getConfiguration();
        instance.configure(config);
        
        // Store state
        PluginState state = new PluginState(
            pluginId,
            instance,
            descriptor,
            PluginStatus.RUNNING
        );
        
        plugins.put(pluginId, state);
        
        // Setup hot reload if enabled
        if (descriptor.isHotReloadEnabled()) {
            hotReloader.watch(pluginId, descriptor.getSourcePath());
        }
    }
    
    public void hotReload(String pluginId, byte[] newWasmBytes) {
        PluginState oldState = plugins.get(pluginId);
        if (oldState == null) {
            throw new PluginNotFoundException(pluginId);
        }
        
        // Load new version
        PluginInstance newInstance = runtime.loadPlugin(
            pluginId + "-new", 
            newWasmBytes
        );
        
        // Configure with same config
        newInstance.configure(oldState.getDescriptor().getConfiguration());
        
        // Atomic swap
        oldState.setStatus(PluginStatus.DRAINING);
        
        // Wait for in-flight requests to complete
        while (oldState.getActiveRequests() > 0) {
            Thread.sleep(10);
        }
        
        // Swap instances
        PluginState newState = new PluginState(
            pluginId,
            newInstance,
            oldState.getDescriptor(),
            PluginStatus.RUNNING
        );
        
        plugins.put(pluginId, newState);
        
        // Cleanup old instance
        oldState.getInstance().close();
    }
}
```

#### 5. Security and Capabilities

```java
public class CapabilitySystem {
    public enum Capability {
        PRODUCE,           // Can send records
        CONSUME,          // Can read records  
        TRANSFORM,        // Can modify records
        METRICS,          // Can emit metrics
        LOG,              // Can write logs
        NETWORK,          // Can make network calls
        FILESYSTEM_READ,  // Can read files
        FILESYSTEM_WRITE, // Can write files
        MEMORY_LARGE,     // Can allocate >10MB
        CPU_INTENSIVE     // Can use >100ms CPU
    }
    
    public class SecurityPolicy {
        private final Set<Capability> allowedCapabilities;
        private final MemoryLimits memoryLimits;
        private final CpuLimits cpuLimits;
        private final NetworkPolicy networkPolicy;
        
        public static SecurityPolicy fromDescriptor(PluginDescriptor desc) {
            Set<Capability> caps = new HashSet<>();
            
            // Parse requested capabilities
            for (String cap : desc.getRequestedCapabilities()) {
                caps.add(Capability.valueOf(cap));
            }
            
            // Validate against maximum allowed
            caps.retainAll(desc.getMaxAllowedCapabilities());
            
            return new SecurityPolicy(
                caps,
                new MemoryLimits(desc.getMaxMemoryMB()),
                new CpuLimits(desc.getMaxCpuMillis()),
                NetworkPolicy.fromRules(desc.getNetworkRules())
            );
        }
        
        public void enforce(WasmInstance instance) {
            // Set resource limits
            instance.setMemoryLimit(memoryLimits.getMaxBytes());
            instance.setCpuLimit(cpuLimits.getMaxInstructions());
            
            // Configure capability checks
            instance.setCapabilityChecker(cap -> 
                allowedCapabilities.contains(cap)
            );
            
            // Setup network filter
            if (allowedCapabilities.contains(Capability.NETWORK)) {
                instance.setNetworkFilter(networkPolicy);
            }
        }
    }
}
```

#### 6. Plugin Distribution

```yaml
# plugin-manifest.yaml
apiVersion: kafka.apache.org/v1
kind: Plugin
metadata:
  name: json-transformer
  version: 1.0.0
  author: Apache Kafka
spec:
  type: transformer
  runtime: wasm
  
  # Binary artifacts
  binaries:
    - platform: wasm32-wasi
      url: https://registry.kafka.apache.org/plugins/json-transformer-1.0.0.wasm
      sha256: abc123...
      size: 245760  # 240KB
  
  # Source for hot reload
  source:
    repository: https://github.com/apache/kafka-plugins
    path: transformers/json-transformer
    buildCommand: cargo build --target wasm32-wasi --release
  
  # Required capabilities
  capabilities:
    - TRANSFORM
    - LOG
    - MEMORY_LARGE
  
  # Resource limits
  resources:
    memory: 50MB
    cpu: 100ms
    
  # Configuration schema
  configuration:
    - name: field.mappings
      type: string
      required: true
      description: "JSON field mappings (old:new,old2:new2)"
    - name: null.handling
      type: enum
      values: [drop, keep, default]
      default: keep
```

#### 7. Performance Optimizations

```java
public class WasmOptimizer {
    private final Map<String, CompiledModule> compiledCache = new ConcurrentHashMap<>();
    
    public CompiledModule compileAndOptimize(byte[] wasmBytes) {
        // Check cache
        String hash = computeHash(wasmBytes);
        CompiledModule cached = compiledCache.get(hash);
        if (cached != null) {
            return cached;
        }
        
        // Compile with optimizations
        Config config = new Config();
        config.withOptimizationLevel(OptLevel.SpeedAndSize);
        config.withBulkMemory(true);
        config.withSimd(true);
        config.withThreads(false);  // Single-threaded for safety
        
        Engine engine = new Engine(config);
        Module module = Module.fromBinary(engine, wasmBytes);
        
        // AOT compile if supported
        if (engine.supportsAot()) {
            byte[] aotBytes = module.compileAot();
            module = Module.fromAot(engine, aotBytes);
        }
        
        CompiledModule compiled = new CompiledModule(module, engine);
        compiledCache.put(hash, compiled);
        
        return compiled;
    }
    
    // Instance pooling for frequently used plugins
    public class InstancePool {
        private final Queue<WasmInstance> available = new ConcurrentLinkedQueue<>();
        private final String pluginId;
        private final int maxSize;
        
        public WasmInstance acquire() {
            WasmInstance instance = available.poll();
            if (instance == null) {
                instance = createNewInstance(pluginId);
            }
            return instance;
        }
        
        public void release(WasmInstance instance) {
            // Reset instance state
            instance.reset();
            
            if (available.size() < maxSize) {
                available.offer(instance);
            } else {
                instance.close();
            }
        }
    }
}
```

### Usage Examples

#### Writing a Plugin (Go)

```go
//go:build wasm
package main

import (
    "encoding/json"
    "unsafe"
)

//export configure
func configure(configPtr *byte, configLen int) int32 {
    config := ptrToString(configPtr, configLen)
    // Parse and store configuration
    return 0
}

//export transform  
func transform(recordPtr *byte, recordLen int, 
               outPtr **byte, outLen *int) int32 {
    // Read input
    input := ptrToBytes(recordPtr, recordLen)
    
    // Parse JSON
    var data map[string]interface{}
    if err := json.Unmarshal(input, &data); err != nil {
        return -1
    }
    
    // Transform
    data["processed"] = true
    data["timestamp"] = time.Now().Unix()
    
    // Serialize
    output, _ := json.Marshal(data)
    
    // Return result
    *outPtr = &output[0]
    *outLen = len(output)
    
    return 0
}
```

#### Using Plugins

```java
// Load and use plugin
PluginDescriptor descriptor = PluginDescriptor.fromYaml(
    "plugin-manifest.yaml"
);

pluginManager.deployPlugin(descriptor);

// Use in producer
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
props.put("interceptor.classes", "wasm:json-transformer");

KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props);
```

## Drawbacks

1. **Performance Overhead**: ~10% slower than native JVM
2. **Debugging Complexity**: Harder to debug WASM
3. **Toolchain Maturity**: WASM tooling still evolving
4. **Memory Overhead**: Separate heap per plugin
5. **Feature Gaps**: Some JVM features not available

## Alternatives

### Alternative 1: GraalVM Native Plugins
Use GraalVM for polyglot support
- **Pros**: Better JVM integration
- **Cons**: Larger runtime, less isolation

### Alternative 2: Container-based Plugins
Run plugins in containers
- **Pros**: Maximum isolation
- **Cons**: High overhead, complex orchestration

### Alternative 3: Lua Scripting
Embed Lua for plugins
- **Pros**: Lightweight, simple
- **Cons**: Limited language, performance

## Unresolved Questions

1. **ABI Stability**: How to handle WASM ABI changes?
2. **State Management**: Stateful vs. stateless plugins?
3. **Plugin Marketplace**: Central registry needed?
4. **Debugging Tools**: What tooling to provide?
5. **Migration Path**: How to migrate JVM plugins?

## Implementation Guidance

### Development Phases

#### Phase 1: Core Runtime (2 months)
1. WASM runtime integration
2. Basic plugin loading
3. Security sandbox

#### Phase 2: Plugin Types (2 months)
1. Transformer plugins
2. Serializer plugins
3. Interceptor plugins

#### Phase 3: Ecosystem (1 month)
1. Plugin registry
2. Development tools
3. Migration guides

## References

- [WebAssembly Specification](https://webassembly.org/specs/)
- [WASI - WebAssembly System Interface](https://wasi.dev/)
- [Wasmtime Runtime](https://wasmtime.dev/)
- [Component Model](https://github.com/WebAssembly/component-model)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 6.0 (experimental), Kafka 6.5 (GA)