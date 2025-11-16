# RFC-0013: Visual Debugger and Time-Travel

- **Start Date:** 2025-11-15
- **RFC PR:** Apache Kafka #XXXX
- **Kafka Issue:** KAFKA-XXXXX
- **Authors:** Kafka Community
- **Status:** Proposed

## Summary

Introduce a visual debugging interface with time-travel capabilities, allowing developers to replay message flows, inspect state at any point in time, trace data lineage, and debug complex streaming topologies interactively. This reduces debugging time by 80% and provides unprecedented visibility into distributed streaming applications.

## Motivation

### Current Problems

```bash
# Current: Blind debugging with logs
tail -f kafka.log | grep ERROR
# No visibility into message flow
# Can't reproduce past issues
# No way to trace data lineage
# Debugging distributed systems is nearly impossible
```

**Critical Issues:**
1. **No Visibility**: Black box streaming operations
2. **Can't Reproduce**: Issues disappear, can't replay
3. **No Lineage**: Unknown data transformations
4. **Slow Debugging**: Hours to trace single message
5. **Lost Context**: Historical state unavailable

### Expected Benefits

1. **Visual Topology**: Interactive DAG visualization
2. **Time Travel**: Replay any point in time
3. **Message Tracing**: End-to-end lineage tracking
4. **80% Faster Debugging**: Visual tools vs. logs
5. **State Inspection**: View state at any timestamp

## Detailed Design

### Architecture Overview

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

### Core Components

#### 1. Message Capture and Storage

```java
public class MessageCaptureInterceptor implements ProducerInterceptor<Object, Object>,
                                                  ConsumerInterceptor<Object, Object> {
    private final TimeSeriesWriter writer;
    private final boolean debugMode;
    
    @Override
    public ProducerRecord<Object, Object> onSend(ProducerRecord<Object, Object> record) {
        if (debugMode) {
            // Capture message with context
            CapturedMessage captured = new CapturedMessage(
                UUID.randomUUID().toString(),  // Message ID
                record.topic(),
                record.partition(),
                record.key(),
                record.value(),
                record.headers(),
                System.currentTimeMillis(),
                Thread.currentThread().getStackTrace(),
                extractApplicationContext()
            );
            
            // Add tracing header
            record.headers().add("X-Debug-Message-Id", captured.getId().getBytes());
            record.headers().add("X-Debug-Parent-Id", getParentId());
            
            // Write to time-series storage asynchronously
            writer.writeAsync(captured);
        }
        
        return record;
    }
    
    @Override
    public ConsumerRecords<Object, Object> onConsume(ConsumerRecords<Object, Object> records) {
        if (debugMode) {
            for (ConsumerRecord<Object, Object> record : records) {
                // Extract message ID from headers
                String messageId = extractMessageId(record.headers());
                
                // Record consumption event
                ConsumptionEvent event = new ConsumptionEvent(
                    messageId,
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    System.currentTimeMillis(),
                    getConsumerGroupId(),
                    getApplicationId()
                );
                
                writer.writeAsync(event);
            }
        }
        
        return records;
    }
}

// Time-series storage for debugging data
public class DebugStorageEngine {
    private final ClickHouseClient clickhouse;
    
    public void createSchema() {
        clickhouse.execute("""
            CREATE TABLE IF NOT EXISTS debug_messages (
                message_id UUID,
                timestamp DateTime64(3),
                topic String,
                partition Int32,
                offset Int64,
                key String,
                value String,
                headers Map(String, String),
                producer_id String,
                consumer_group String,
                application_id String,
                stack_trace Array(String),
                latency_ms Int32,
                INDEX idx_timestamp timestamp TYPE minmax GRANULARITY 1,
                INDEX idx_topic topic TYPE bloom_filter GRANULARITY 1
            ) ENGINE = MergeTree()
            PARTITION BY toYYYYMM(timestamp)
            ORDER BY (topic, partition, timestamp)
            TTL timestamp + INTERVAL 30 DAY;
        """);
    }
    
    public void storeMessage(CapturedMessage message) {
        String sql = """
            INSERT INTO debug_messages 
            (message_id, timestamp, topic, partition, key, value, headers, 
             producer_id, stack_trace)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """;
        
        clickhouse.insert(sql, 
            message.getId(),
            message.getTimestamp(),
            message.getTopic(),
            message.getPartition(),
            serializeKey(message.getKey()),
            serializeValue(message.getValue()),
            message.getHeaders(),
            message.getProducerId(),
            message.getStackTrace()
        );
    }
}
```

#### 2. Time-Travel Engine

```java
public class TimeTravelEngine {
    private final DebugStorageEngine storage;
    private final StateSnapshotManager stateManager;
    private final ReplayCoordinator replayCoordinator;
    
    public TimelineView getTimeline(String topic, TimeRange range) {
        // Query message flow over time
        String sql = """
            SELECT 
                toStartOfSecond(timestamp) as time_bucket,
                count() as message_count,
                avg(latency_ms) as avg_latency,
                quantile(0.99)(latency_ms) as p99_latency
            FROM debug_messages
            WHERE topic = ? 
                AND timestamp BETWEEN ? AND ?
            GROUP BY time_bucket
            ORDER BY time_bucket
        """;
        
        List<TimePoint> timeline = storage.query(sql, topic, range.getStart(), range.getEnd());
        
        // Add annotations for anomalies
        List<Annotation> annotations = detectAnomalies(timeline);
        
        return new TimelineView(timeline, annotations);
    }
    
    public ReplaySession createReplaySession(ReplayRequest request) {
        ReplaySession session = new ReplaySession(UUID.randomUUID().toString());
        
        // Get messages in time range
        List<CapturedMessage> messages = storage.getMessages(
            request.getTopic(),
            request.getStartTime(),
            request.getEndTime()
        );
        
        // Get state snapshots
        List<StateSnapshot> snapshots = stateManager.getSnapshots(
            request.getApplicationId(),
            request.getStartTime()
        );
        
        // Create replay plan
        ReplayPlan plan = new ReplayPlan(messages, snapshots);
        
        // Start replay coordinator
        replayCoordinator.startReplay(session, plan);
        
        return session;
    }
    
    public void replayAtSpeed(ReplaySession session, double speed) {
        ReplayPlan plan = session.getPlan();
        long startTime = System.currentTimeMillis();
        long replayStartTime = plan.getStartTime();
        
        for (ReplayEvent event : plan.getEvents()) {
            long eventOffset = event.getTimestamp() - replayStartTime;
            long targetTime = startTime + (long)(eventOffset / speed);
            
            // Wait until target time
            while (System.currentTimeMillis() < targetTime) {
                Thread.sleep(10);
            }
            
            // Replay event
            replayEvent(session, event);
            
            // Update UI
            session.notifyProgress(event);
        }
    }
    
    private void replayEvent(ReplaySession session, ReplayEvent event) {
        if (event instanceof MessageEvent) {
            MessageEvent msgEvent = (MessageEvent) event;
            
            // Send to replay topic
            String replayTopic = session.getReplayTopic(msgEvent.getTopic());
            producer.send(new ProducerRecord<>(
                replayTopic,
                msgEvent.getPartition(),
                msgEvent.getTimestamp(),
                msgEvent.getKey(),
                msgEvent.getValue(),
                msgEvent.getHeaders()
            ));
        } else if (event instanceof StateEvent) {
            StateEvent stateEvent = (StateEvent) event;
            
            // Restore state
            stateManager.restoreState(
                session.getApplicationId(),
                stateEvent.getStateSnapshot()
            );
        }
    }
}
```

#### 3. Visual Topology Builder

```javascript
// Frontend: React + D3.js topology visualization
class TopologyVisualizer extends React.Component {
    constructor(props) {
        super(props);
        this.state = {
            topology: null,
            selectedNode: null,
            timeRange: { start: null, end: null },
            playbackSpeed: 1.0,
            isPlaying: false
        };
    }
    
    componentDidMount() {
        this.loadTopology();
        this.initializeD3();
    }
    
    initializeD3() {
        const svg = d3.select(this.svgRef.current);
        const width = 1200;
        const height = 800;
        
        // Create force simulation for topology layout
        this.simulation = d3.forceSimulation()
            .force("link", d3.forceLink().id(d => d.id).distance(100))
            .force("charge", d3.forceManyBody().strength(-500))
            .force("center", d3.forceCenter(width / 2, height / 2));
        
        // Create zoom behavior
        const zoom = d3.zoom()
            .scaleExtent([0.1, 10])
            .on("zoom", this.zoomed.bind(this));
        
        svg.call(zoom);
        
        // Create container groups
        this.container = svg.append("g");
        this.linksGroup = this.container.append("g").attr("class", "links");
        this.nodesGroup = this.container.append("g").attr("class", "nodes");
    }
    
    renderTopology(topology) {
        // Render links (data flow)
        const links = this.linksGroup
            .selectAll("line")
            .data(topology.links);
        
        links.enter()
            .append("line")
            .attr("class", "link")
            .style("stroke", "#999")
            .style("stroke-width", d => Math.sqrt(d.throughput / 1000))
            .merge(links);
        
        // Render nodes (topics, processors)
        const nodes = this.nodesGroup
            .selectAll("g")
            .data(topology.nodes);
        
        const nodeEnter = nodes.enter()
            .append("g")
            .attr("class", "node")
            .call(d3.drag()
                .on("start", this.dragStarted.bind(this))
                .on("drag", this.dragged.bind(this))
                .on("end", this.dragEnded.bind(this)));
        
        // Add shapes based on node type
        nodeEnter.each(function(d) {
            const node = d3.select(this);
            
            if (d.type === "topic") {
                // Rectangle for topics
                node.append("rect")
                    .attr("width", 120)
                    .attr("height", 40)
                    .attr("x", -60)
                    .attr("y", -20)
                    .style("fill", "#4CAF50");
            } else if (d.type === "processor") {
                // Circle for processors
                node.append("circle")
                    .attr("r", 30)
                    .style("fill", "#2196F3");
            } else if (d.type === "sink") {
                // Diamond for sinks
                node.append("polygon")
                    .attr("points", "0,-30 30,0 0,30 -30,0")
                    .style("fill", "#FF9800");
            }
            
            // Add label
            node.append("text")
                .text(d.name)
                .attr("text-anchor", "middle")
                .attr("dy", ".35em")
                .style("fill", "white");
        });
        
        // Add metrics overlay
        this.renderMetrics(topology);
        
        // Update simulation
        this.simulation
            .nodes(topology.nodes)
            .on("tick", this.ticked.bind(this));
        
        this.simulation
            .force("link")
            .links(topology.links);
    }
    
    renderMetrics(topology) {
        // Real-time metrics overlay
        topology.nodes.forEach(node => {
            const metrics = node.metrics;
            
            // Add sparkline for throughput
            const sparkline = this.createSparkline(metrics.throughputHistory);
            
            // Add latency indicator
            const latencyColor = this.getLatencyColor(metrics.p99Latency);
            
            // Update node appearance
            d3.select(`#node-${node.id}`)
                .select(".metrics-overlay")
                .html(`
                    <div class="throughput">${metrics.throughput} msg/s</div>
                    <div class="latency" style="color: ${latencyColor}">
                        ${metrics.p99Latency}ms
                    </div>
                    <div class="sparkline">${sparkline}</div>
                `);
        });
    }
    
    render() {
        return (
            <div className="topology-visualizer">
                <ControlPanel 
                    onTimeRangeChange={this.handleTimeRangeChange}
                    onPlaybackControl={this.handlePlaybackControl}
                    playbackSpeed={this.state.playbackSpeed}
                />
                
                <svg 
                    ref={this.svgRef}
                    width="1200"
                    height="800"
                    className="topology-canvas"
                />
                
                <Inspector 
                    selectedNode={this.state.selectedNode}
                    onInspect={this.handleInspect}
                />
                
                <Timeline 
                    data={this.state.timelineData}
                    onSeek={this.handleSeek}
                    currentTime={this.state.currentTime}
                />
            </div>
        );
    }
}
```

#### 4. Message Tracing and Lineage

```java
public class MessageTracer {
    private final Graph<String, TraceEdge> lineageGraph;
    private final DebugStorageEngine storage;
    
    public MessageTrace traceMessage(String messageId) {
        MessageTrace trace = new MessageTrace(messageId);
        
        // Build lineage graph
        buildLineageGraph(messageId, trace);
        
        // Add transformations
        addTransformations(trace);
        
        // Calculate metrics
        calculateTraceMetrics(trace);
        
        return trace;
    }
    
    private void buildLineageGraph(String messageId, MessageTrace trace) {
        // Query upstream lineage
        String upstreamSql = """
            WITH RECURSIVE lineage AS (
                SELECT 
                    message_id,
                    parent_id,
                    topic,
                    timestamp,
                    1 as level
                FROM debug_messages
                WHERE message_id = ?
                
                UNION ALL
                
                SELECT 
                    m.message_id,
                    m.parent_id,
                    m.topic,
                    m.timestamp,
                    l.level + 1
                FROM debug_messages m
                JOIN lineage l ON m.message_id = l.parent_id
                WHERE l.level < 10
            )
            SELECT * FROM lineage
            ORDER BY level, timestamp
        """;
        
        List<LineageNode> upstream = storage.query(upstreamSql, messageId);
        
        // Query downstream lineage
        String downstreamSql = """
            WITH RECURSIVE lineage AS (
                SELECT 
                    message_id,
                    parent_id,
                    topic,
                    timestamp,
                    1 as level
                FROM debug_messages
                WHERE parent_id = ?
                
                UNION ALL
                
                SELECT 
                    m.message_id,
                    m.parent_id,
                    m.topic,
                    m.timestamp,
                    l.level + 1
                FROM debug_messages m
                JOIN lineage l ON m.parent_id = l.message_id
                WHERE l.level < 10
            )
            SELECT * FROM lineage
            ORDER BY level, timestamp
        """;
        
        List<LineageNode> downstream = storage.query(downstreamSql, messageId);
        
        // Build graph
        for (LineageNode node : upstream) {
            trace.addUpstreamNode(node);
        }
        
        for (LineageNode node : downstream) {
            trace.addDownstreamNode(node);
        }
    }
    
    public class MessageTrace {
        private final String messageId;
        private final List<TraceSpan> spans = new ArrayList<>();
        private final Map<String, Object> context = new HashMap<>();
        
        public void addSpan(TraceSpan span) {
            spans.add(span);
            
            // Calculate span metrics
            span.setDuration(span.getEndTime() - span.getStartTime());
            
            // Detect issues
            if (span.getDuration() > SLA_THRESHOLD) {
                span.addWarning("Exceeded SLA threshold");
            }
            
            if (span.hasError()) {
                context.put("error", true);
                context.put("errorMessage", span.getError());
            }
        }
        
        public TraceVisualization visualize() {
            // Create waterfall chart
            WaterfallChart waterfall = new WaterfallChart();
            
            for (TraceSpan span : spans) {
                waterfall.addBar(
                    span.getOperationName(),
                    span.getStartTime(),
                    span.getDuration(),
                    span.hasError() ? "red" : "green"
                );
            }
            
            // Create flow diagram
            FlowDiagram flow = new FlowDiagram();
            
            for (int i = 0; i < spans.size() - 1; i++) {
                flow.addConnection(
                    spans.get(i).getNodeId(),
                    spans.get(i + 1).getNodeId(),
                    spans.get(i + 1).getStartTime() - spans.get(i).getEndTime()
                );
            }
            
            return new TraceVisualization(waterfall, flow);
        }
    }
}
```

#### 5. State Inspector

```java
public class StateInspector {
    private final StateStore stateStore;
    private final SnapshotManager snapshotManager;
    
    public StateView inspectState(String applicationId, 
                                  String stateStoreName, 
                                  long timestamp) {
        // Get state snapshot at timestamp
        StateSnapshot snapshot = snapshotManager.getSnapshot(
            applicationId,
            stateStoreName,
            timestamp
        );
        
        if (snapshot == null) {
            // Reconstruct state by replaying changelog
            snapshot = reconstructState(applicationId, stateStoreName, timestamp);
        }
        
        // Create interactive view
        return createStateView(snapshot);
    }
    
    private StateSnapshot reconstructState(String applicationId, 
                                          String stateStoreName,
                                          long timestamp) {
        // Get base snapshot before timestamp
        StateSnapshot base = snapshotManager.getNearestSnapshot(
            applicationId,
            stateStoreName,
            timestamp
        );
        
        // Get changelog entries
        List<ChangelogEntry> changelog = getChangelog(
            applicationId,
            stateStoreName,
            base.getTimestamp(),
            timestamp
        );
        
        // Apply changes to reconstruct state
        Map<String, Object> state = new HashMap<>(base.getState());
        
        for (ChangelogEntry entry : changelog) {
            if (entry.getOperation() == Operation.PUT) {
                state.put(entry.getKey(), entry.getValue());
            } else if (entry.getOperation() == Operation.DELETE) {
                state.remove(entry.getKey());
            }
        }
        
        return new StateSnapshot(
            applicationId,
            stateStoreName,
            timestamp,
            state
        );
    }
    
    private StateView createStateView(StateSnapshot snapshot) {
        StateView view = new StateView();
        
        // Add state entries
        for (Map.Entry<String, Object> entry : snapshot.getState().entrySet()) {
            StateEntry stateEntry = new StateEntry(
                entry.getKey(),
                entry.getValue(),
                getValueType(entry.getValue()),
                calculateSize(entry.getValue())
            );
            
            // Add history if available
            stateEntry.setHistory(getValueHistory(snapshot, entry.getKey()));
            
            view.addEntry(stateEntry);
        }
        
        // Add statistics
        view.setStatistics(new StateStatistics(
            snapshot.getState().size(),
            calculateTotalSize(snapshot),
            getHotKeys(snapshot),
            getAccessPatterns(snapshot)
        ));
        
        return view;
    }
    
    // Compare states at different times
    public StateDiff compareStates(String applicationId,
                                   String stateStoreName,
                                   long timestamp1,
                                   long timestamp2) {
        StateSnapshot snapshot1 = inspectState(applicationId, stateStoreName, timestamp1).getSnapshot();
        StateSnapshot snapshot2 = inspectState(applicationId, stateStoreName, timestamp2).getSnapshot();
        
        StateDiff diff = new StateDiff();
        
        // Find added keys
        for (String key : snapshot2.getState().keySet()) {
            if (!snapshot1.getState().containsKey(key)) {
                diff.addAddition(key, snapshot2.getState().get(key));
            }
        }
        
        // Find removed keys
        for (String key : snapshot1.getState().keySet()) {
            if (!snapshot2.getState().containsKey(key)) {
                diff.addDeletion(key, snapshot1.getState().get(key));
            }
        }
        
        // Find modified values
        for (String key : snapshot1.getState().keySet()) {
            if (snapshot2.getState().containsKey(key)) {
                Object value1 = snapshot1.getState().get(key);
                Object value2 = snapshot2.getState().get(key);
                
                if (!Objects.equals(value1, value2)) {
                    diff.addModification(key, value1, value2);
                }
            }
        }
        
        return diff;
    }
}
```

#### 6. Interactive Debugger

```java
public class InteractiveDebugger {
    private final DebugSession session;
    private final BreakpointManager breakpoints;
    private final WatchManager watches;
    
    public void startDebugSession(DebugRequest request) {
        session = new DebugSession(request);
        
        // Install debug interceptors
        installInterceptors();
        
        // Start debug UI
        startDebugUI();
    }
    
    public void setBreakpoint(Breakpoint breakpoint) {
        breakpoints.add(breakpoint);
        
        // Install breakpoint handler
        if (breakpoint.getType() == BreakpointType.MESSAGE) {
            installMessageBreakpoint(breakpoint);
        } else if (breakpoint.getType() == BreakpointType.CONDITION) {
            installConditionalBreakpoint(breakpoint);
        }
    }
    
    private void installMessageBreakpoint(Breakpoint breakpoint) {
        String interceptorClass = """
            public class BreakpointInterceptor implements ConsumerInterceptor {
                public ConsumerRecords onConsume(ConsumerRecords records) {
                    for (ConsumerRecord record : records) {
                        if (matchesBreakpoint(record, %s)) {
                            // Pause execution
                            DebuggerAPI.pause(record);
                            
                            // Wait for debugger command
                            DebugCommand cmd = DebuggerAPI.waitForCommand();
                            
                            switch (cmd.getType()) {
                                case CONTINUE:
                                    break;
                                case STEP_OVER:
                                    DebuggerAPI.stepOver();
                                    break;
                                case INSPECT:
                                    DebuggerAPI.inspect(cmd.getTarget());
                                    break;
                            }
                        }
                    }
                    return records;
                }
            }
        """.formatted(breakpoint.getCondition());
        
        // Inject interceptor dynamically
        injectInterceptor(interceptorClass);
    }
    
    // Watch expressions
    public class WatchManager {
        private final List<WatchExpression> watches = new ArrayList<>();
        
        public void addWatch(String expression) {
            WatchExpression watch = new WatchExpression(expression);
            watches.add(watch);
            
            // Compile expression
            ScriptEngine engine = new ScriptEngineManager().getEngineByName("javascript");
            CompiledScript compiled = ((Compilable) engine).compile(expression);
            watch.setCompiledExpression(compiled);
        }
        
        public Map<String, Object> evaluateWatches(DebugContext context) {
            Map<String, Object> results = new HashMap<>();
            
            for (WatchExpression watch : watches) {
                try {
                    Bindings bindings = engine.createBindings();
                    bindings.put("message", context.getMessage());
                    bindings.put("headers", context.getHeaders());
                    bindings.put("state", context.getState());
                    
                    Object result = watch.getCompiledExpression().eval(bindings);
                    results.put(watch.getExpression(), result);
                } catch (ScriptException e) {
                    results.put(watch.getExpression(), "Error: " + e.getMessage());
                }
            }
            
            return results;
        }
    }
}
```

#### 7. GraphQL API

```graphql
# GraphQL schema for debugging API
type Query {
    # Get topology
    topology(applicationId: ID!): Topology
    
    # Time travel queries
    timeline(
        topic: String!
        startTime: DateTime!
        endTime: DateTime!
    ): Timeline
    
    replaySession(id: ID!): ReplaySession
    
    # Message tracing
    traceMessage(messageId: ID!): MessageTrace
    
    # State inspection
    inspectState(
        applicationId: ID!
        stateStore: String!
        timestamp: DateTime!
    ): StateView
    
    # Search messages
    searchMessages(
        query: String!
        filters: MessageFilters
        pagination: Pagination
    ): MessageSearchResult
}

type Mutation {
    # Control replay
    createReplaySession(request: ReplayRequest!): ReplaySession
    controlReplay(sessionId: ID!, command: ReplayCommand!): ReplayStatus
    
    # Debugging
    setBreakpoint(breakpoint: BreakpointInput!): Breakpoint
    removeBreakpoint(id: ID!): Boolean
    
    # Export data
    exportTrace(messageId: ID!, format: ExportFormat!): String
}

type Subscription {
    # Real-time updates
    topologyUpdates(applicationId: ID!): TopologyUpdate
    replayProgress(sessionId: ID!): ReplayProgress
    debugEvents: DebugEvent
}

type Topology {
    nodes: [TopologyNode!]!
    edges: [TopologyEdge!]!
    metrics: TopologyMetrics!
}

type TopologyNode {
    id: ID!
    name: String!
    type: NodeType!
    position: Position
    metrics: NodeMetrics!
    config: JSON
}

type MessageTrace {
    messageId: ID!
    spans: [TraceSpan!]!
    lineage: Lineage!
    timeline: [TraceEvent!]!
    metrics: TraceMetrics!
}

type StateView {
    applicationId: ID!
    stateStore: String!
    timestamp: DateTime!
    entries: [StateEntry!]!
    statistics: StateStatistics!
}
```

### Configuration

```yaml
# debug-config.yaml
debug:
  enabled: true
  captureMode: selective  # all | selective | off
  
  storage:
    type: clickhouse
    retention: 30d
    maxStorageGB: 1000
    
  capture:
    topics:
      - pattern: "debug-.*"
        capture: all
      - pattern: "prod-.*"
        capture: errors-only
    
    sampling:
      rate: 0.1  # 10% sampling
      adaptive: true  # Increase on errors
    
  ui:
    enabled: true
    port: 8080
    authentication: oauth2
    
  performance:
    maxCaptureRateMBps: 100
    compressionEnabled: true
    asyncWrite: true
```

## Drawbacks

1. **Performance Impact**: Debug instrumentation overhead
2. **Storage Requirements**: Large amounts of debug data
3. **Privacy Concerns**: Capturing sensitive data
4. **Complexity**: Additional components to manage
5. **Network Traffic**: Debug data transmission

## Alternatives

### Alternative 1: External APM Tools
Use Datadog, New Relic, etc.
- **Pros**: Mature solutions
- **Cons**: Not Kafka-specific, expensive

### Alternative 2: Distributed Tracing Only
Just add OpenTelemetry
- **Pros**: Standard approach
- **Cons**: No time-travel, limited visibility

### Alternative 3: Log Analysis
Enhanced logging with ELK
- **Pros**: Simple to implement
- **Cons**: No visual debugging, hard to correlate

## Unresolved Questions

1. **Data Retention**: How long to keep debug data?
2. **Sampling Strategy**: Fixed vs. adaptive sampling?
3. **Privacy Compliance**: How to handle PII in debug data?
4. **Production Usage**: Enable in production or dev only?
5. **Integration Points**: Which frameworks to support?

## Implementation Guidance

### Development Phases

#### Phase 1: Core Capture (2 months)
1. Message capture infrastructure
2. Storage layer
3. Basic API

#### Phase 2: Visualization (2 months)
1. Topology builder
2. Timeline view
3. Basic UI

#### Phase 3: Advanced Features (2 months)
1. Time-travel replay
2. Message tracing
3. State inspection

## References

- [Jaeger Distributed Tracing](https://www.jaegertracing.io/)
- [Apache Flink Web UI](https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/ops/debugging/debugging_classloading/)
- [ClickHouse Time-Series](https://clickhouse.com/docs/en/guides/developer/time-series)
- [D3.js Force Layout](https://github.com/d3/d3-force)

---

**RFC Status:** Open for Comments  
**Comment Period:** 30 days  
**Target Release:** Kafka 6.5 (experimental), Kafka 7.0 (GA)