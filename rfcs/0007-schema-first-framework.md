# RFC-0007: Schema-First Development Framework

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Introduce a schema-first development framework with built-in Schema Registry, automatic schema evolution, type-safe code generation, and declarative stream definitions. This reduces boilerplate code by 70%, ensures compile-time type safety, and brings Kafka development to modern API-first standards.

## Motivation

### Current Problems

```java
// Current: Manual serialization, no type safety
Properties props = new Properties();
props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

producer.send(new ProducerRecord<>("my-topic", 
    "{\"userId\":\"123\",\"amount\":99.99}")); // String-based, error-prone
```

**Critical Issues:**
1. **No Type Safety**: Runtime serialization errors
2. **External Dependency**: Separate Schema Registry deployment
3. **Manual Evolution**: Complex schema compatibility management
4. **Boilerplate Code**: Repetitive serializer configuration
5. **Poor Developer Experience**: No IDE support, no code completion

### Expected Benefits

1. **Type Safety**: Compile-time guarantees
2. **Code Generation**: Automatic client generation
3. **Built-in Registry**: No external dependencies
4. **Automatic Evolution**: Safe schema updates
5. **Developer Velocity**: 70% less boilerplate

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                Schema Definition Layer                   │
│              (YAML/JSON/Protobuf/Avro)                  │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│               Built-in Schema Registry                   │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Storage │  │ Evolution │  │ Validator │            │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                Code Generation Engine                    │
│     (Java, Python, Go, TypeScript, Rust)                │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│              Type-Safe Client Libraries                  │
│         (Generated Producers/Consumers)                  │
└─────────────────────────────────────────────────────────┘
```

### Core Components

#### 1. Schema Definition Format

```yaml
# kafka-schemas.yaml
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
      - name: metadata
        type: map
        valueType: string
    
    evolution:
      compatibility: BACKWARD
      migrations:
        - from: v1
          to: v2
          transform: |
            if (!record.metadata) {
              record.metadata = {};
            }
    
  - name: OrderEvent
    type: record
    topic: order-events
    partitionKey: orderId
    fields:
      - name: orderId
        type: string
      - name: userId
        type: string
        reference: UserEvent.userId  # Foreign key reference
      - name: items
        type: array
        items:
          type: record
          fields:
            - name: productId
              type: string
            - name: quantity
              type: int
            - name: price
              type: decimal(10,2)
```

#### 2. Built-in Schema Registry

```java
public class EmbeddedSchemaRegistry {
    private final KRaftMetadataLog metadataLog;
    private final Map<String, SchemaMetadata> schemas = new ConcurrentHashMap<>();
    private final SchemaValidator validator;
    private final SchemaEvolutionEngine evolutionEngine;
    
    public SchemaRegistrationResult register(Schema schema) {
        // Validate schema
        ValidationResult validation = validator.validate(schema);
        if (!validation.isValid()) {
            return SchemaRegistrationResult.failure(validation.getErrors());
        }
        
        // Check compatibility
        Schema existing = schemas.get(schema.getName());
        if (existing != null) {
            CompatibilityResult compatibility = 
                evolutionEngine.checkCompatibility(existing, schema);
            
            if (!compatibility.isCompatible()) {
                return SchemaRegistrationResult.failure(
                    "Incompatible schema change: " + compatibility.getReason()
                );
            }
            
            // Generate migration if needed
            if (compatibility.requiresMigration()) {
                Migration migration = evolutionEngine.generateMigration(
                    existing, schema
                );
                schema.addMigration(migration);
            }
        }
        
        // Store in KRaft metadata log
        SchemaMetadata metadata = new SchemaMetadata(
            schema.getName(),
            schema.getVersion(),
            schema.toJson(),
            System.currentTimeMillis()
        );
        
        metadataLog.append(new SchemaRegistrationRecord(metadata));
        schemas.put(schema.getName(), metadata);
        
        return SchemaRegistrationResult.success(metadata.getId());
    }
    
    public Schema getSchema(String name, int version) {
        SchemaMetadata metadata = schemas.get(name);
        if (metadata != null && metadata.getVersion() == version) {
            return Schema.fromJson(metadata.getSchemaJson());
        }
        return null;
    }
}
```

#### 3. Code Generation Engine

```java
public class CodeGenerator {
    private final Map<Language, LanguageGenerator> generators = Map.of(
        Language.JAVA, new JavaGenerator(),
        Language.PYTHON, new PythonGenerator(),
        Language.GO, new GoGenerator(),
        Language.TYPESCRIPT, new TypeScriptGenerator(),
        Language.RUST, new RustGenerator()
    );
    
    public void generateCode(Schema schema, Language language, Path outputDir) {
        LanguageGenerator generator = generators.get(language);
        
        // Generate data classes
        String dataClass = generator.generateDataClass(schema);
        Path dataClassPath = outputDir.resolve(
            generator.getFileName(schema.getName())
        );
        Files.write(dataClassPath, dataClass.getBytes());
        
        // Generate producer
        String producer = generator.generateProducer(schema);
        Path producerPath = outputDir.resolve(
            generator.getProducerFileName(schema.getName())
        );
        Files.write(producerPath, producer.getBytes());
        
        // Generate consumer
        String consumer = generator.generateConsumer(schema);
        Path consumerPath = outputDir.resolve(
            generator.getConsumerFileName(schema.getName())
        );
        Files.write(consumerPath, consumer.getBytes());
    }
}

// Example: Java code generation
public class JavaGenerator implements LanguageGenerator {
    @Override
    public String generateDataClass(Schema schema) {
        StringBuilder sb = new StringBuilder();
        
        sb.append("package ").append(schema.getNamespace()).append(";\n\n");
        sb.append("import com.fasterxml.jackson.annotation.*;\n");
        sb.append("import java.time.Instant;\n");
        sb.append("import java.util.Map;\n\n");
        
        sb.append("@JsonIgnoreProperties(ignoreUnknown = true)\n");
        sb.append("public class ").append(schema.getName()).append(" {\n");
        
        // Fields
        for (Field field : schema.getFields()) {
            sb.append("    private ")
              .append(javaType(field.getType()))
              .append(" ")
              .append(field.getName())
              .append(";\n");
        }
        
        // Constructors
        sb.append("\n    public ").append(schema.getName()).append("() {}\n\n");
        
        // Constructor with all fields
        sb.append("    public ").append(schema.getName()).append("(");
        String params = schema.getFields().stream()
            .map(f -> javaType(f.getType()) + " " + f.getName())
            .collect(Collectors.joining(", "));
        sb.append(params).append(") {\n");
        
        for (Field field : schema.getFields()) {
            sb.append("        this.").append(field.getName())
              .append(" = ").append(field.getName()).append(";\n");
        }
        sb.append("    }\n");
        
        // Getters and setters
        for (Field field : schema.getFields()) {
            // Getter
            sb.append("\n    public ").append(javaType(field.getType()))
              .append(" get").append(capitalize(field.getName()))
              .append("() {\n");
            sb.append("        return ").append(field.getName()).append(";\n");
            sb.append("    }\n");
            
            // Setter
            sb.append("\n    public void set")
              .append(capitalize(field.getName()))
              .append("(").append(javaType(field.getType()))
              .append(" ").append(field.getName()).append(") {\n");
            sb.append("        this.").append(field.getName())
              .append(" = ").append(field.getName()).append(";\n");
            sb.append("    }\n");
        }
        
        sb.append("}\n");
        return sb.toString();
    }
    
    @Override
    public String generateProducer(Schema schema) {
        return String.format("""
            package %s;
            
            import org.apache.kafka.clients.producer.*;
            import java.util.Properties;
            import java.util.concurrent.Future;
            
            public class %sProducer implements AutoCloseable {
                private final KafkaProducer<String, %s> producer;
                private static final String TOPIC = "%s";
                
                public %sProducer(Properties props) {
                    props.put("key.serializer", 
                        "org.apache.kafka.common.serialization.StringSerializer");
                    props.put("value.serializer", 
                        "%s.%sSerializer");
                    
                    this.producer = new KafkaProducer<>(props);
                }
                
                public Future<RecordMetadata> send(%s record) {
                    String key = record.get%s();
                    return producer.send(
                        new ProducerRecord<>(TOPIC, key, record)
                    );
                }
                
                public void close() {
                    producer.close();
                }
            }
            """,
            schema.getNamespace(),
            schema.getName(),
            schema.getName(),
            schema.getTopic(),
            schema.getName(),
            schema.getNamespace(),
            schema.getName(),
            schema.getName(),
            capitalize(schema.getPartitionKey())
        );
    }
}
```

#### 4. Automatic Schema Evolution

```java
public class SchemaEvolutionEngine {
    
    public CompatibilityResult checkCompatibility(
            Schema oldSchema, 
            Schema newSchema) {
        
        CompatibilityMode mode = newSchema.getCompatibilityMode();
        
        switch (mode) {
            case BACKWARD:
                return checkBackwardCompatibility(oldSchema, newSchema);
            case FORWARD:
                return checkForwardCompatibility(oldSchema, newSchema);
            case FULL:
                return checkFullCompatibility(oldSchema, newSchema);
            case NONE:
                return CompatibilityResult.compatible();
            default:
                throw new IllegalArgumentException("Unknown mode: " + mode);
        }
    }
    
    private CompatibilityResult checkBackwardCompatibility(
            Schema oldSchema, 
            Schema newSchema) {
        
        // New schema can read old data
        for (Field oldField : oldSchema.getFields()) {
            if (oldField.isRequired()) {
                Field newField = newSchema.getField(oldField.getName());
                if (newField == null) {
                    return CompatibilityResult.incompatible(
                        "Required field removed: " + oldField.getName()
                    );
                }
                if (!isTypeCompatible(oldField.getType(), newField.getType())) {
                    return CompatibilityResult.incompatible(
                        "Type changed for field: " + oldField.getName()
                    );
                }
            }
        }
        
        // New fields must have defaults
        for (Field newField : newSchema.getFields()) {
            if (!oldSchema.hasField(newField.getName())) {
                if (newField.isRequired() && !newField.hasDefault()) {
                    return CompatibilityResult.incompatible(
                        "New required field without default: " + newField.getName()
                    );
                }
            }
        }
        
        return CompatibilityResult.compatible();
    }
    
    public Migration generateMigration(Schema from, Schema to) {
        Migration migration = new Migration(from.getVersion(), to.getVersion());
        
        // Handle removed fields
        for (Field oldField : from.getFields()) {
            if (!to.hasField(oldField.getName())) {
                migration.addStep(new RemoveFieldStep(oldField.getName()));
            }
        }
        
        // Handle added fields
        for (Field newField : to.getFields()) {
            if (!from.hasField(newField.getName())) {
                migration.addStep(new AddFieldStep(
                    newField.getName(),
                    newField.getDefault()
                ));
            }
        }
        
        // Handle type changes
        for (Field newField : to.getFields()) {
            Field oldField = from.getField(newField.getName());
            if (oldField != null && !oldField.getType().equals(newField.getType())) {
                migration.addStep(new TypeChangeStep(
                    newField.getName(),
                    oldField.getType(),
                    newField.getType()
                ));
            }
        }
        
        return migration;
    }
}
```

#### 5. CLI Tool

```bash
# Generate code from schema
kafka-schema generate \
  --schema kafka-schemas.yaml \
  --language java \
  --output ./generated/java

# Register schemas with cluster
kafka-schema register \
  --cluster localhost:9092 \
  --schema kafka-schemas.yaml

# Validate compatibility
kafka-schema validate \
  --schema new-schema.yaml \
  --against current-schema.yaml

# Show schema evolution history
kafka-schema history --topic user-events
```

#### 6. Maven/Gradle Plugin

```xml
<!-- Maven plugin -->
<plugin>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-schema-maven-plugin</artifactId>
    <version>6.0.0</version>
    <configuration>
        <schemas>
            <schema>src/main/resources/kafka-schemas.yaml</schema>
        </schemas>
        <language>java</language>
        <outputDirectory>${project.build.directory}/generated-sources/kafka</outputDirectory>
    </configuration>
    <executions>
        <execution>
            <goals>
                <goal>generate</goal>
            </goals>
        </execution>
    </executions>
</plugin>
```

### Usage Example

```java
// Generated type-safe code
UserEvent event = new UserEvent(
    "user-123",
    EventType.CREATED,
    Instant.now(),
    Map.of("source", "mobile-app")
);

// Type-safe producer
try (UserEventProducer producer = new UserEventProducer(props)) {
    Future<RecordMetadata> future = producer.send(event);
    RecordMetadata metadata = future.get();
    System.out.println("Sent to partition: " + metadata.partition());
}

// Type-safe consumer
try (UserEventConsumer consumer = new UserEventConsumer(props)) {
    consumer.subscribe();
    
    while (true) {
        List<UserEvent> events = consumer.poll(Duration.ofSeconds(1));
        for (UserEvent e : events) {
            // Compile-time type safety
            String userId = e.getUserId();
            EventType type = e.getEventType();
            processEvent(userId, type);
        }
    }
}
```

## Drawbacks

1. **Additional Complexity**: Another layer of abstraction
2. **Lock-in**: Kafka-specific schema format
3. **Migration Effort**: Existing schemas need conversion
4. **Code Generation**: Build process complexity
5. **Language Support**: Not all languages supported initially

## Alternatives

### Alternative 1: Continue with External Registry
Use Confluent Schema Registry
- **Pros**: Mature, widely adopted
- **Cons**: External dependency, not integrated

### Alternative 2: Protocol Buffers Only
Standardize on protobuf
- **Pros**: Industry standard, good tooling
- **Cons**: Not all use cases fit protobuf

### Alternative 3: OpenAPI Integration
Use OpenAPI/AsyncAPI specs
- **Pros**: Industry standard
- **Cons**: Not designed for streaming

## Unresolved Questions

1. **Schema Format**: Custom vs. adopt existing (Avro, Protobuf)?
2. **Versioning Strategy**: How to handle breaking changes?
3. **Multi-cluster**: Schema synchronization across clusters?
4. **Performance**: Code generation at runtime vs. build time?
5. **IDE Support**: Custom plugins needed?

## Implementation Guidance

### Development Phases

#### Phase 1: Core Registry (2 months)
1. Built-in schema storage
2. Basic validation
3. REST API

#### Phase 2: Code Generation (2 months)
1. Java generator
2. Python generator
3. Maven/Gradle plugins

#### Phase 3: Evolution (1 month)
1. Compatibility checking
2. Migration generation
3. Version management

## References

- [Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/)
- [Protocol Buffers](https://developers.google.com/protocol-buffers)
- [Apache Avro](https://avro.apache.org/)
- [AsyncAPI](https://www.asyncapi.com/)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 5.5 (beta), Kafka 6.0 (GA)