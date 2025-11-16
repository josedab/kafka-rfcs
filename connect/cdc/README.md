# Kafka Connect CDC Module

This module provides built-in Change Data Capture (CDC) capabilities for Apache Kafka.

## Overview

The CDC module enables native database change streaming with:

- **Sub-second latency**: Direct integration with database change logs
- **Transaction consistency**: Preserves ACID boundaries
- **Schema evolution**: Automatic schema change handling
- **Multiple databases**: Support for MySQL, PostgreSQL, and more

## Supported Databases

- **MySQL**: Binary log (binlog) based CDC
- **PostgreSQL**: Logical replication based CDC
- **Oracle**: (Planned) GoldenGate integration
- **SQL Server**: (Planned) Change Tracking

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    CDC Control Plane                     │
│           (Discovery, Configuration, Monitoring)         │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                  CDC Capture Engine                      │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Binary  │  │  Query   │  │  Trigger │             │
│  │   Log    │  │   Log    │  │   Based  │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│               Change Processing Pipeline                 │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │  Schema  │  │Transform │  │  Filter  │             │
│  │Evolution │  │  Engine  │  │  Engine  │             │
│  └──────────┘  └──────────┘  └──────────┘             │
└────────────────────────┬────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────┐
│                   Kafka Topics Layer                     │
│      (Change Events, Schema History, Snapshots)          │
└─────────────────────────────────────────────────────────┘
```

## Quick Start

### Configuration

Create a CDC configuration file (see `src/main/resources/cdc-config-example.yaml`):

```yaml
cdc:
  enabled: true
  sources:
    - name: mysql-main
      type: mysql
      connection:
        hostname: localhost
        port: 3306
        database: mydb
        username: cdc_user
        password: secret
      tables:
        included: ["users", "orders"]
```

### Usage

```java
// Create CDC manager
CDCManager manager = new CDCManager();

// Create CDC source
CDCSource source = manager.createSource(
    "mysql-main",
    DatabaseType.MYSQL,
    connectionConfig,
    captureConfig
);

// Start capturing changes
manager.startCapture(source.getId());
```

## Features

### Schema Evolution

Automatic handling of schema changes:
- Column additions
- Column removals
- Type changes (with compatibility checking)

### Transaction Boundaries

Preserves database transaction boundaries:
- All changes in a transaction published atomically
- Transaction IDs preserved
- Commit/rollback events tracked

### Initial Snapshots

Three snapshot strategies:
- **Blocking**: Lock and snapshot all tables
- **Incremental**: Watermark-based incremental snapshot
- **Parallel**: Parallel snapshot by key ranges

### Filtering and Transformation

- Table/column filtering
- Operation filtering (INSERT/UPDATE/DELETE)
- Data masking for sensitive fields
- Custom transformations

### Monitoring

Built-in monitoring:
- Capture lag tracking
- Event throughput metrics
- Error rates
- Health checks
- Alerting

## Components

- `DatabaseCaptureAgent`: Base class for database-specific CDC agents
- `MySQLCaptureAgent`: MySQL binary log reader
- `PostgreSQLCaptureAgent`: PostgreSQL logical replication
- `SchemaEvolutionManager`: Handles schema changes
- `TransactionBoundaryTracker`: Preserves transaction boundaries
- `SnapshotManager`: Creates initial snapshots
- `CDCFilterEngine`: Filters and transforms events
- `CDCMonitor`: Monitoring and alerting

## Development

### Building

```bash
./gradlew :connect:cdc:build
```

### Testing

```bash
./gradlew :connect:cdc:test
```

## References

- [RFC-0015: Built-in CDC](../../rfcs/0015-built-in-cdc.md)
- [Debezium Architecture](https://debezium.io/documentation/reference/architecture.html)
- [MySQL Binary Log](https://dev.mysql.com/doc/internals/en/binary-log.html)
- [PostgreSQL Logical Decoding](https://www.postgresql.org/docs/current/logicaldecoding.html)
