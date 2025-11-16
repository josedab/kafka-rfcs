// Kafka JSON Transformer Plugin in Rust
// Demonstrates a WASM plugin that transforms JSON records

use serde_json::{Value, Map};
use std::collections::HashMap;
use std::ffi::CStr;
use std::os::raw::c_char;
use std::slice;

// Global state for the plugin
static mut TRANSFORMER: Option<JsonTransformer> = None;

#[derive(Default)]
struct JsonTransformer {
    config: HashMap<String, String>,
    field_mappings: HashMap<String, String>,
}

impl JsonTransformer {
    fn configure(&mut self, config_str: &str) -> i32 {
        // Parse configuration
        // Expected format: "field.mappings=old:new,old2:new2"
        for line in config_str.lines() {
            if let Some((key, value)) = line.split_once('=') {
                self.config.insert(key.to_string(), value.to_string());
            }
        }

        // Parse field mappings
        if let Some(mappings) = self.config.get("field.mappings") {
            for mapping in mappings.split(',') {
                if let Some((old_field, new_field)) = mapping.split_once(':') {
                    self.field_mappings.insert(
                        old_field.trim().to_string(),
                        new_field.trim().to_string()
                    );
                }
            }
        }

        kafka_log(2, &format!("Configured with {} field mappings", self.field_mappings.len()));
        0 // Success
    }

    fn transform(&self, record_bytes: &[u8]) -> Result<Vec<u8>, String> {
        // Parse JSON
        let mut json: Value = serde_json::from_slice(record_bytes)
            .map_err(|e| format!("JSON parse error: {}", e))?;

        // Apply field mappings
        if let Some(obj) = json.as_object_mut() {
            let mut updates = Vec::new();
            for (old_field, new_field) in &self.field_mappings {
                if let Some(value) = obj.get(old_field).cloned() {
                    updates.push((old_field.clone(), new_field.clone(), value));
                }
            }

            // Apply updates
            for (old_field, new_field, value) in updates {
                obj.remove(&old_field);
                obj.insert(new_field, value);
            }

            // Add metadata
            obj.insert("_transformed".to_string(), Value::Bool(true));
            obj.insert("_timestamp".to_string(),
                Value::Number(kafka_get_timestamp().into()));
        }

        // Serialize back to JSON
        serde_json::to_vec(&json)
            .map_err(|e| format!("JSON serialize error: {}", e))
    }
}

// Exported functions called by Kafka host

#[no_mangle]
pub extern "C" fn configure(config_ptr: *const u8, config_len: usize) -> i32 {
    unsafe {
        let config_bytes = slice::from_raw_parts(config_ptr, config_len);
        let config_str = std::str::from_utf8(config_bytes).unwrap_or("");

        // Initialize transformer if needed
        if TRANSFORMER.is_none() {
            TRANSFORMER = Some(JsonTransformer::default());
        }

        if let Some(transformer) = TRANSFORMER.as_mut() {
            transformer.configure(config_str)
        } else {
            -1
        }
    }
}

#[no_mangle]
pub extern "C" fn transform(
    record_ptr: *const u8,
    record_len: usize,
    out_ptr: *mut *mut u8,
    out_len: *mut usize
) -> i32 {
    unsafe {
        let transformer = match TRANSFORMER.as_ref() {
            Some(t) => t,
            None => return -1,
        };

        // Read input record
        let record_bytes = slice::from_raw_parts(record_ptr, record_len);

        // Transform
        match transformer.transform(record_bytes) {
            Ok(result) => {
                // Allocate memory in host and copy result
                let ptr = kafka_alloc(result.len());
                std::ptr::copy(result.as_ptr(), ptr, result.len());
                *out_ptr = ptr;
                *out_len = result.len();
                0 // Success
            }
            Err(e) => {
                kafka_log(0, &format!("Transform error: {}", e));
                -1
            }
        }
    }
}

#[no_mangle]
pub extern "C" fn close() {
    unsafe {
        kafka_log(2, "Closing transformer plugin");
        TRANSFORMER = None;
    }
}

// Host function imports - these are provided by Kafka

extern "C" {
    fn kafka_alloc(size: usize) -> *mut u8;
    fn kafka_free(ptr: *mut u8);
    fn kafka_log_raw(level: i32, msg_ptr: *const u8, msg_len: usize);
    fn kafka_get_timestamp() -> u64;
}

// Helper functions

fn kafka_log(level: i32, message: &str) {
    unsafe {
        kafka_log_raw(level, message.as_ptr(), message.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_transform() {
        let mut transformer = JsonTransformer::default();
        transformer.configure("field.mappings=old_name:new_name");

        let input = r#"{"old_name": "value", "other": "data"}"#;
        let result = transformer.transform(input.as_bytes()).unwrap();
        let output: Value = serde_json::from_slice(&result).unwrap();

        assert!(output.get("new_name").is_some());
        assert!(output.get("old_name").is_none());
        assert_eq!(output.get("new_name").unwrap(), "value");
    }
}
