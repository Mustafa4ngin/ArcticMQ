# ArcticMQ

High-performance, zero-dependency in-memory message broker written in Go. ArcticMQ provides topic-based pub/sub messaging with persistent storage, consumer groups, dead-letter queues, and a custom binary wire protocol — all built using only the Go standard library.

## Features

### Core Messaging
- **Topic-based Pub/Sub** — publish messages to topics with automatic fan-out to subscribers via bounded worker pools
- **Consumer Groups** — partition-aware consumption with automatic round-robin rebalancing
- **Priority Queues** — binary heap implementation with O(log n) enqueue/dequeue and per-ID index
- **Delay Queues** — schedule future delivery using a 256-slot timing wheel with sorted overflow
- **Message Deduplication** — sliding window deduplicator prevents duplicate processing
- **Message TTL** — background cleaner goroutine removes expired messages automatically
- **Message Compression** — flate-based payload compression with automatic size detection
- **Priority Escalation** — configurable aging escalates priority of long-waiting messages
- **Batch Operations** — batch publish and consume APIs for high-throughput workloads

### Reliability
- **Dead-Letter Queues** — configurable retry with exponential/linear/fixed/jittered backoff
- **Circuit Breaker** — protects retry operations with Open/HalfOpen/Closed state machine
- **DLQ Scheduler** — periodic retry of eligible dead letters with configurable intervals
- **Backpressure Monitor** — detects slow consumers and triggers configurable callbacks
- **Graceful Shutdown** — drains in-flight messages before closing connections

### Storage
- **Write-Ahead Log** — append-only WAL with automatic rotation and CRC32 integrity checks
- **Segment Storage** — key-value segments with tombstone deletion and in-memory offset maps
- **Index** — binary-search optimized index with checkpoint/recovery support
- **Compaction** — streaming segment compaction with automatic scheduling
- **WAL Recovery** — replays WAL records on startup for crash recovery
- **Garbage Collection** — reclaims space from tombstoned segment entries
- **Write Batching** — batches multiple writes for efficient WAL flushing

### Networking
- **Custom Binary Protocol** — efficient TCP wire protocol with magic bytes, CRC32 checksums, and frame flags
- **18 Command Types** — PUBLISH, SUBSCRIBE, ACK, NACK, PING/PONG, CREATE/DELETE TOPIC, and more
- **Connection Pooling** — client-side connection pool with health checking
- **Rate Limiting** — per-connection token bucket rate limiter
- **Authentication** — SHA-256 token-based auth with TTL and revocation
- **Middleware Chain** — lifecycle hooks for OnConnect, OnDisconnect, OnMessage, OnError, OnAuth

### Observability
- **Structured Logging** — leveled logger with fields (Debug/Info/Warn/Error/Fatal)
- **Metrics Registry** — counters, gauges, and sliding-window histograms with percentile support
- **Prometheus Export** — text exposition format output for metrics scraping
- **Request Tracing** — span-based tracing with parent-child relationships and tags
- **Audit Logging** — records administrative operations with actor and resource tracking
- **Stats History** — ring buffer of metric snapshots for time-series monitoring
- **System Stats** — runtime metrics (goroutines, heap, GC stats)
- **Slow Op Detector** — identifies operations exceeding configurable duration thresholds
- **Dashboard Aggregator** — combines all metrics for dashboard display

### Operations
- **Wildcard Routing** — trie-based topic matching with `*` (single-level) and `>` (multi-level) wildcards
- **Topic Retention** — configurable max-bytes, max-messages, and max-age retention policies
- **Partition Load Balancer** — tracks per-partition load and detects hot spots
- **Consumer Lag Calculator** — per-partition and total lag computation
- **Header-based Filtering** — composite filters (AND/OR/NOT) for consumer-side message filtering
- **Admin API** — runtime management with pluggable action handlers
- **Config Loader** — environment variable and JSON file configuration loading
- **Health Checks** — component-level health reporting with latency tracking

## Architecture

```
┌─────────┐     ┌──────────────┐     ┌──────────┐
│  Client  │────▶│    Server    │────▶│  Broker  │
│  + Pool  │     │  + Auth      │     │  + Router│
└─────────┘     │  + RateLimit │     │  + Dedup │
                │  + Middleware│     │  + Clean │
                └──────────────┘     └────┬─────┘
                                          │
          ┌───────────────────────────────┼──────────────────────┐
          ▼                               ▼                      ▼
    ┌──────────┐                  ┌────────────┐         ┌────────────┐
    │  Topics  │                  │  Consumer  │         │    DLQ     │
    │ Partitions│                 │   Groups   │         │  + Retry   │
    │ FIFO/PQ  │                  │  + Offsets │         │  + Circuit │
    │ Delay/Ring│                 │  + Filters │         │  + Sched   │
    └────┬─────┘                  └────────────┘         └────────────┘
         │
    ┌────▼─────────────────────────┐
    │        Storage Engine        │
    │  WAL → Index → Segments      │
    │  + Recovery + GC + Compact   │
    │  + Batch Writer + Checkpoint │
    └──────────────────────────────┘
         │
    ┌────▼─────────────────────────┐
    │       Observability          │
    │  Logging + Metrics + Tracing │
    │  + Audit + Health + Dashboard│
    └──────────────────────────────┘
```

## Quick Start

```bash
# Build
go build -o arcticmq ./cmd/arcticmq

# Build with version metadata
go build -ldflags "-X main.Version=1.0.0 -X main.BuildTime=$(date -u +%Y-%m-%dT%H:%M:%SZ) -X main.GitCommit=$(git rev-parse --short HEAD)" -o arcticmq ./cmd/arcticmq

# Run
./arcticmq

# Run with flags
./arcticmq --host 0.0.0.0 --port 6542 --max-connections 2048

# Run with environment variables
ARCTICMQ_HOST=0.0.0.0 ARCTICMQ_PORT=6542 ./arcticmq

# Show version
./arcticmq --version

# Run tests
go test ./...

# Run benchmarks
go test -bench=. ./tests/
```

## Configuration

ArcticMQ supports configuration via (in priority order):
1. **Environment variables** — `ARCTICMQ_HOST`, `ARCTICMQ_PORT`, `ARCTICMQ_MAX_CONNECTIONS`, etc.
2. **JSON config file** — structured configuration
3. **CLI flags** — `--host`, `--port`, `--max-connections`
4. **Defaults** — sensible production defaults

### JSON Config Example

```json
{
  "server": {
    "host": "0.0.0.0",
    "port": 6542,
    "max_connections": 1024,
    "max_message_size": 1048576
  },
  "broker": {
    "max_topics": 1000,
    "max_partitions": 64,
    "default_partitions": 4,
    "message_ttl": "24h"
  },
  "storage": {
    "enabled": true,
    "data_dir": "./data",
    "segment_size": 67108864
  }
}
```

## Project Structure

```
ArcticMQ/
├── cmd/arcticmq/           # Entry point with flag parsing and signal handling
├── pkg/
│   ├── broker/             # Core broker logic
│   │   ├── broker.go       # Broker orchestration, publish/subscribe
│   │   ├── topic.go        # Topic management, partitions, fan-out
│   │   ├── router.go       # Trie-based wildcard routing
│   │   ├── cleaner.go      # TTL enforcement background worker
│   │   ├── dedup.go        # Sliding window deduplication
│   │   ├── backpressure.go # Slow consumer detection
│   │   ├── retention.go    # Topic retention policies
│   │   └── partition.go    # Partition load balancing
│   ├── client/             # Client library with connection pooling
│   ├── config/             # Configuration management and loading
│   ├── consumer/           # Consumer groups, offsets, lag, filtering
│   ├── dlq/                # Dead-letter queue, retry, circuit breaker, scheduler
│   ├── logging/            # Structured logging and audit trail
│   ├── message/            # Core message types, compression, batch
│   ├── metrics/            # Counters, gauges, histograms, Prometheus export
│   ├── protocol/           # Binary wire protocol, framing, codecs
│   ├── queue/              # Queue implementations (FIFO, priority, delay, ring)
│   ├── server/             # TCP server, auth, rate limiting, middleware
│   ├── storage/            # WAL, segments, index, compaction, recovery
│   ├── tracing/            # Request tracing and slow operation detection
│   └── version/            # Version and build metadata
├── tests/                  # Integration and benchmark tests
├── environment/            # Dockerfile
├── go.mod
├── LICENSE
└── DEVNOTES.md
```

## Wire Protocol

ArcticMQ uses a custom binary protocol with the following frame format:

```
┌────────┬─────────┬───────┬─────────┬────────┬──────────┬─────────┐
│ Magic  │ Version │ Flags │ Command │ Length │ Checksum │ Payload │
│ 1 byte │ 1 byte  │ 1 byte│ 1 byte  │ 4 bytes│ 4 bytes  │ N bytes │
│  0xAC  │    1    │       │         │        │  CRC32   │         │
└────────┴─────────┴───────┴─────────┴────────┴──────────┴─────────┘
```

### Supported Commands

| Code | Command         | Description                    |
|------|-----------------|--------------------------------|
| 1    | PUBLISH         | Publish a message to a topic   |
| 2    | SUBSCRIBE       | Subscribe to a topic           |
| 3    | UNSUBSCRIBE     | Unsubscribe from a topic       |
| 4    | ACK             | Acknowledge a message          |
| 5    | NACK            | Negative-acknowledge           |
| 6    | PING            | Connection keepalive           |
| 7    | PONG            | Keepalive response             |
| 8    | CREATE_TOPIC    | Create a new topic             |
| 9    | DELETE_TOPIC    | Delete an existing topic       |
| 10   | LIST_TOPICS     | List all topics                |
| 11   | JOIN_GROUP      | Join a consumer group          |
| 12   | LEAVE_GROUP     | Leave a consumer group         |
| 13   | COMMIT_OFFSET   | Commit consumer offset         |
| 14   | FETCH           | Fetch messages from a topic    |
| 15   | ERROR           | Error response                 |
| 16   | OK              | Success response               |
| 17   | HEARTBEAT       | Consumer group heartbeat       |
| 18   | STATS           | Get broker statistics          |

## Testing

```bash
# Run all tests
go test ./...

# Run with race detector
go test -race ./...

# Run specific package tests
go test ./pkg/broker/ -v

# Run benchmarks
go test -bench=. -benchmem ./tests/
```

## License

MIT