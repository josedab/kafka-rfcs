#!/bin/bash
# Build script for Go WASM plugin

set -e

echo "Building Kafka Go Transformer WASM plugin..."

# Build for WASM
GOOS=wasip1 GOARCH=wasm go build -o go-transformer.wasm main.go

# Copy to output directory
mkdir -p ../../target/wasm-plugins
cp go-transformer.wasm ../../target/wasm-plugins/

# Get file size
SIZE=$(wc -c < go-transformer.wasm)
SIZE_KB=$((SIZE / 1024))

echo "Build complete!"
echo "Output: target/wasm-plugins/go-transformer.wasm"
echo "Size: ${SIZE_KB}KB"

# Optionally optimize with wasm-opt (if available)
if command -v wasm-opt &> /dev/null; then
    echo "Optimizing with wasm-opt..."
    wasm-opt -Oz \
        ../../target/wasm-plugins/go-transformer.wasm \
        -o ../../target/wasm-plugins/go-transformer-opt.wasm

    OPT_SIZE=$(wc -c < ../../target/wasm-plugins/go-transformer-opt.wasm)
    OPT_SIZE_KB=$((OPT_SIZE / 1024))
    echo "Optimized size: ${OPT_SIZE_KB}KB"
fi
