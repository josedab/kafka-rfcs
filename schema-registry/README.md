# Kafka Schema-First Framework

Implementation of [RFC-0007: Schema-First Development Framework](../rfcs/0007-schema-first-framework.md).

## Overview

This module provides a schema-first development framework for Kafka with:

- **Built-in Schema Registry**: No external dependencies needed
- **Type-Safe Code Generation**: Automatic generation of producers and consumers
- **Schema Evolution**: Automatic compatibility checking and migrations
- **Multi-Language Support**: Java, Python, Go, TypeScript, Rust (Java implemented)
- **CLI Tools**: Command-line interface for schema operations

## Features

### 1. Schema Definition

Define your Kafka topics and data structures in YAML:

```yaml
version: "1.0"
namespace: com.example.events

schemas:
  - name: UserEvent
    type: record
    topic: user-events
    partitionKey: userId
    fields:
      - name: userId
        type: string
        required: true
      - name: eventType
        type: enum
        values: [CREATED, UPDATED, DELETED]
      - name: timestamp
        type: timestamp
        default: now()

    evolution:
      compatibility: BACKWARD
```

### 2. Code Generation

Generate type-safe client code:

```bash
kafka-schema generate \
  --schema user-events.yaml \
  --language java \
  --output ./generated/java
```

### 3. Type-Safe Usage

Use the generated code:

```java
// Type-safe event creation
UserEvent event = new UserEvent(
    "user-123",
    EventType.CREATED,
    Instant.now()
);

// Type-safe producer
try (UserEventProducer producer = new UserEventProducer(props)) {
    producer.send(event);
}

// Type-safe consumer
try (UserEventConsumer consumer = new UserEventConsumer(props)) {
    consumer.subscribe();
    List<UserEvent> events = consumer.poll(Duration.ofSeconds(1));
    for (UserEvent e : events) {
        System.out.println("User: " + e.getUserId());
    }
}
```

## Core Components

### Schema Model
- `Schema`: Represents a schema definition
- `Field`: Represents a field in a schema
- `FieldType`: Supported data types
- `CompatibilityMode`: Schema evolution modes

### Schema Registry
- `EmbeddedSchemaRegistry`: Built-in schema storage
- `SchemaValidator`: Schema validation
- `SchemaEvolutionEngine`: Compatibility checking and migrations

### Code Generation
- `CodeGenerator`: Main code generation engine
- `JavaGenerator`: Java code generator
- Support for multiple languages (extensible)

### CLI Tool
- `SchemaCommand`: Command-line interface for schema operations

## Usage Examples

### Validate a Schema

```bash
kafka-schema validate --schema my-schema.yaml
```

### Check Compatibility

```bash
kafka-schema validate \
  --schema new-schema.yaml \
  --against current-schema.yaml
```

### Register Schema

```bash
kafka-schema register --schema my-schema.yaml
```

### List Schemas

```bash
kafka-schema list
```

### View Schema History

```bash
kafka-schema history --topic user-events
```

## Supported Field Types

- `string`: String values
- `int`: 32-bit integers
- `long`: 64-bit integers
- `float`: 32-bit floating point
- `double`: 64-bit floating point
- `boolean`: True/false values
- `timestamp`: Date and time
- `decimal`: Arbitrary precision decimals
- `enum`: Enumerated values
- `array`: Lists of values
- `map`: Key-value mappings
- `record`: Nested records

## Compatibility Modes

- **BACKWARD**: New schema can read old data
- **FORWARD**: Old schema can read new data
- **FULL**: Both backward and forward compatible
- **NONE**: No compatibility checking

## Examples

See `src/main/resources/examples/` for complete examples:
- `user-events.yaml`: User event schema
- `order-events.yaml`: Order event schema with nested records

## Building

This module is built as part of the main Kafka build:

```bash
./gradlew :schema-registry:build
```

## Testing

Run the tests:

```bash
./gradlew :schema-registry:test
```

## Future Enhancements

- Additional language generators (Python, Go, TypeScript, Rust)
- Maven/Gradle plugin for build-time code generation
- Schema Registry REST API
- Integration with KRaft metadata log
- Schema versioning UI
- Advanced migration transformations
- Schema documentation generation

## License

Licensed under the Apache License, Version 2.0.
