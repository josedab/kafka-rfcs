# Kafka Visual Debugger

A comprehensive visual debugging and time-travel solution for Apache Kafka, providing unprecedented visibility into distributed streaming applications.

## Features

- **Message Capture**: Capture and store messages with full context including headers, timestamps, and stack traces
- **Time-Travel Debugging**: Replay message flows at any point in time with adjustable playback speed
- **Visual Topology**: Interactive DAG visualization of Kafka Streams topologies
- **Message Tracing**: End-to-end lineage tracking with waterfall charts and flow diagrams
- **State Inspection**: View and compare state stores at any timestamp
- **Interactive Debugging**: Set breakpoints and watches on message flows
- **GraphQL API**: Query debugging data with a flexible GraphQL interface
- **React UI**: Modern web interface with D3.js visualizations

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                   Web UI (React + D3.js)                 │
│          (Topology View, Timeline, Inspector)            │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                  GraphQL API Gateway                     │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │ Topology │  │Time-Travel│  │  Trace   │             │
│  │  Service │  │  Service  │  │  Service │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│              Debug Instrumentation Layer                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Message │  │   State  │  │  Metrics │             │
│  │  Capture │  │ Snapshot │  │  Capture │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│              Time-Series Storage (ClickHouse)            │
│         (Messages, States, Metrics, Lineage)             │
└─────────────────────────────────────────────────────────┘
```

## Quick Start

### Prerequisites

- Java 11 or higher
- Apache Kafka 3.6.0+
- ClickHouse (for time-series storage)
- Node.js 18+ (for UI development)

### Building

```bash
# Build Java backend
cd visual-debugger
mvn clean package

# Build React UI
cd ui
npm install
npm run build
```

### Configuration

Edit `src/main/resources/debug-config.yaml`:

```yaml
debug:
  enabled: true
  captureMode: selective

  storage:
    type: clickhouse
    url: jdbc:clickhouse://localhost:8123/default
    retention: 30d
```

### Running

```bash
# Start ClickHouse
docker run -d -p 8123:8123 clickhouse/clickhouse-server

# Configure Kafka client with debug interceptor
export KAFKA_OPTS="-Dinterceptor.classes=org.apache.kafka.debugger.capture.MessageCaptureInterceptor"

# Start debug UI
cd ui
npm start
```

## Usage

### Enable Debug Capture

Add the interceptor to your Kafka producer/consumer configuration:

```java
Properties props = new Properties();
props.put("interceptor.classes",
    "org.apache.kafka.debugger.capture.MessageCaptureInterceptor");
props.put("debug.enabled", "true");
props.put("debug.storage.url", "jdbc:clickhouse://localhost:8123/default");
```

### Query Messages via GraphQL

```graphql
query TraceMessage {
  traceMessage(messageId: "abc-123") {
    messageId
    spans {
      operationName
      duration
    }
    metrics {
      totalDuration
      errorCount
    }
  }
}
```

### Time-Travel Replay

```graphql
mutation CreateReplay {
  createReplaySession(request: {
    applicationId: "my-app"
    topic: "my-topic"
    startTime: "2025-01-01T00:00:00Z"
    endTime: "2025-01-01T01:00:00Z"
    speed: 2.0
  }) {
    id
    state
  }
}
```

### Set Breakpoints

```graphql
mutation SetBreakpoint {
  setBreakpoint(breakpoint: {
    type: CONDITION
    condition: "headers['user-id'] == '12345'"
  }) {
    id
    enabled
  }
}
```

## Components

### Backend (Java)

- `MessageCaptureInterceptor`: Captures messages with context
- `DebugStorageEngine`: Stores debug data in ClickHouse
- `TimeTravelEngine`: Replays message flows
- `MessageTracer`: Traces message lineage
- `StateInspector`: Views state at any timestamp
- `InteractiveDebugger`: Manages breakpoints and watches

### Frontend (React)

- `TopologyVisualizer`: D3.js-based topology visualization
- `Timeline`: Timeline view with seeking
- `Inspector`: Node inspection panel
- `ControlPanel`: Playback controls

## Performance

- **Capture Overhead**: ~2-5% with 10% sampling
- **Storage**: ~1GB per million messages (compressed)
- **Query Performance**: <100ms for typical queries
- **Replay Speed**: Up to 10x real-time

## Testing

```bash
# Run unit tests
mvn test

# Run integration tests
mvn verify
```

## License

Apache License 2.0

## Contributing

See [CONTRIBUTING.md](../CONTRIBUTING.md) for contribution guidelines.

## References

- [RFC-0013: Visual Debugger and Time-Travel](../rfcs/0013-visual-debugger-time-travel.md)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [ClickHouse Documentation](https://clickhouse.com/docs/)
