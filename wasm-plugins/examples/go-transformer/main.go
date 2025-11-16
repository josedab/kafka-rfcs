//go:build wasm
package main

import (
    "encoding/json"
    "time"
    "unsafe"
)

// Configuration state
var config map[string]string

// Configure the plugin with configuration properties
//
//export configure
func configure(configPtr *byte, configLen int) int32 {
    configStr := ptrToString(configPtr, configLen)
    config = make(map[string]string)

    // Parse simple key=value configuration
    // In real implementation, this would parse more complex formats
    config["initialized"] = "true"
    config["timestamp"] = time.Now().Format(time.RFC3339)

    logMessage(2, "Go transformer configured")
    return 0 // Success
}

// Transform a record
//
//export transform
func transform(recordPtr *byte, recordLen int, outPtr **byte, outLen *int) int32 {
    // Read input
    input := ptrToBytes(recordPtr, recordLen)

    // Parse JSON
    var data map[string]interface{}
    if err := json.Unmarshal(input, &data); err != nil {
        logMessage(0, "JSON parse error: "+err.Error())
        return -1
    }

    // Transform: add processing metadata
    data["processed"] = true
    data["processor"] = "go-transformer"
    data["timestamp"] = time.Now().Unix()

    // Add plugin version
    if config != nil {
        data["plugin_initialized"] = config["initialized"]
    }

    // Serialize
    output, err := json.Marshal(data)
    if err != nil {
        logMessage(0, "JSON serialize error: "+err.Error())
        return -1
    }

    // Allocate memory in host
    ptr := allocate(len(output))
    if ptr == 0 {
        logMessage(0, "Memory allocation failed")
        return -1
    }

    // Copy output to allocated memory
    copy(ptrToBytes((*byte)(unsafe.Pointer(ptr)), len(output)), output)

    // Return result
    *outPtr = (*byte)(unsafe.Pointer(ptr))
    *outLen = len(output)

    return 0 // Success
}

// Close and cleanup
//
//export close
func close() {
    logMessage(2, "Closing Go transformer")
    config = nil
}

// Host function imports

//go:wasmimport kafka alloc
func allocate(size int) uintptr

//go:wasmimport kafka free
func free(ptr uintptr)

//go:wasmimport kafka log
func kafkaLog(level int32, msgPtr uintptr, msgLen int)

//go:wasmimport kafka get_timestamp
func getTimestamp() int64

// Helper functions

func ptrToString(ptr *byte, len int) string {
    return string(ptrToBytes(ptr, len))
}

func ptrToBytes(ptr *byte, len int) []byte {
    if ptr == nil || len == 0 {
        return nil
    }
    return unsafe.Slice(ptr, len)
}

func logMessage(level int32, message string) {
    kafkaLog(level, uintptr(unsafe.Pointer(&[]byte(message)[0])), len(message))
}

func main() {
    // Required for WASM but not used
}
