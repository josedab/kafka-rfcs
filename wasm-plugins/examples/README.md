# Kafka WASM Plugin Examples

This directory contains example WASM plugins demonstrating different plugin types and programming languages.

## Available Examples

### 1. Rust Transformer (`rust-transformer/`)

A JSON field transformation plugin written in Rust.

**Features:**
- Field renaming/mapping
- Metadata injection
- Zero-copy operations where possible

**Build:**
```bash
cd rust-transformer
./build.sh
```

**Size:** ~240KB (optimized)

### 2. Go Transformer (`go-transformer/`)

A JSON transformation plugin written in Go.

**Features:**
- Simple JSON manipulation
- Timestamp injection
- Processing metadata

**Build:**
```bash
cd go-transformer
./build.sh
```

**Size:** Varies by Go version

## Plugin Manifest

See `plugin-manifest.yaml` for a complete example of a plugin descriptor.

## Building Plugins

### Prerequisites

**For Rust:**
```bash
rustup target add wasm32-wasi
cargo install wasm-opt  # Optional, for optimization
```

**For Go:**
```bash
# Go 1.21+ with WASI support
export GOOS=wasip1
export GOARCH=wasm
```

### Build All Examples

```bash
# From this directory
./build-all.sh
```

Output will be in `../target/wasm-plugins/`

## Using Plugins

### Load a Plugin

```java
// Load plugin descriptor
PluginDescriptor descriptor = PluginDescriptor.fromYaml(
    "examples/plugin-manifest.yaml"
);

// Deploy plugin
PluginLifecycleManager manager = new PluginLifecycleManager(runtime);
manager.deployPlugin(descriptor);
```

### Use in Producer

```java
Properties props = new Properties();
props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
props.put("value.serializer", "org.apache.kafka.common.serialization.ByteArraySerializer");
props.put("interceptor.classes", "wasm:json-transformer");
props.put("plugin.json-transformer.field.mappings", "old_name:new_name");

KafkaProducer<String, byte[]> producer = new KafkaProducer<>(props);
```

## Testing Plugins

### Unit Tests

Each example includes unit tests. Run with:

```bash
# Rust
cd rust-transformer
cargo test

# Go
cd go-transformer
go test
```

### Integration Tests

See `../src/test/java/org/apache/kafka/wasm/` for integration tests.

## Performance

Typical performance characteristics:

| Plugin Type | Language | Size  | Startup | Throughput       |
|------------|----------|-------|---------|------------------|
| Transformer| Rust     | 240KB | 5ms     | 100K msgs/sec    |
| Transformer| Go       | 2MB   | 10ms    | 80K msgs/sec     |

## Best Practices

1. **Keep plugins small** - Target <500KB for fast loading
2. **Minimize allocations** - Reuse buffers when possible
3. **Handle errors gracefully** - Return error codes, don't panic
4. **Use logging** - Call kafka_log for debugging
5. **Test thoroughly** - Include unit and integration tests

## Troubleshooting

### Plugin fails to load

- Check WASM magic number (first 4 bytes should be `00 61 73 6D`)
- Verify target is `wasm32-wasi` not `wasm32-unknown-unknown`
- Ensure exported functions match expected signatures

### Memory errors

- Check resource limits in manifest
- Verify proper use of alloc/free host functions
- Look for memory leaks in plugin code

### Performance issues

- Enable optimization in build (`-O3` or `-Oz`)
- Use `wasm-opt` for post-build optimization
- Consider using instance pooling for high-throughput scenarios

## Resources

- [WebAssembly Specification](https://webassembly.org/specs/)
- [WASI Documentation](https://wasi.dev/)
- [Rust WASM Book](https://rustwasm.github.io/docs/book/)
- [Go WASM Guide](https://github.com/golang/go/wiki/WebAssembly)
