#!/bin/bash
# Build script for Rust WASM plugin

set -e

echo "Building Kafka JSON Transformer WASM plugin..."

# Install wasm32-wasi target if not already installed
rustup target add wasm32-wasi

# Build for WASM
cargo build --target wasm32-wasi --release

# Copy to output directory
mkdir -p ../../target/wasm-plugins
cp target/wasm32-wasi/release/kafka_json_transformer.wasm \
   ../../target/wasm-plugins/json-transformer.wasm

# Get file size
SIZE=$(wc -c < ../../target/wasm-plugins/json-transformer.wasm)
SIZE_KB=$((SIZE / 1024))

echo "Build complete!"
echo "Output: target/wasm-plugins/json-transformer.wasm"
echo "Size: ${SIZE_KB}KB"

# Optionally optimize with wasm-opt (if available)
if command -v wasm-opt &> /dev/null; then
    echo "Optimizing with wasm-opt..."
    wasm-opt -Oz \
        ../../target/wasm-plugins/json-transformer.wasm \
        -o ../../target/wasm-plugins/json-transformer-opt.wasm

    OPT_SIZE=$(wc -c < ../../target/wasm-plugins/json-transformer-opt.wasm)
    OPT_SIZE_KB=$((OPT_SIZE / 1024))
    echo "Optimized size: ${OPT_SIZE_KB}KB"
fi
