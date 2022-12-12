# ArcticMQ — Developer Notes

## Overview

ArcticMQ is a high-performance in-memory message broker written in Go (1.22).
It provides topic-based pub/sub, consumer groups, persistent storage, dead-letter
queues, and a custom binary TCP protocol.

## Build & Test

```bash
go build -o arcticmq ./cmd/arcticmq
go test ./... -count=1 -timeout=120s
```

## Module Breakdown

### Core Types
| File | Lines | Description |
|---|---|---|
| `pkg/message/message.go` | ~160 | Message, Priority, Status, Batch types. ID generation via crypto/rand. Clone, headers, expiry, retry logic |
| `pkg/config/config.go` | ~165 | ServerConfig, BrokerConfig, StorageConfig, ConsumerConfig, DLQConfig, MetricsConfig. Defaults + validation |

### Queue Subsystem (`pkg/queue/`)
| File | Lines | Description |
|---|---|---|
| `queue.go` | ~11 | Queue interface (Enqueue, Dequeue, Peek, Len, IsEmpty) |
| `fifo.go` | ~120 | Circular buffer FIFO with auto-growth. Drain() for batch consumption |
| `priority.go` | ~165 | Binary max-heap ordered by Priority + CreatedAt. Remove by ID, DrainByPriority |
| `delay.go` | ~175 | Timing wheel (256 slots, 10ms tick) + overflow list. Schedule, Advance, Cancel |
| `ringbuf.go` | ~155 | Power-of-2 ring buffer with bitwise masking. WriteBatch/ReadBatch |

### Storage Engine (`pkg/storage/`)
| File | Lines | Description |
|---|---|---|
| `wal.go` | ~200 | Write-ahead log with CRC32-IEEE checksums. Auto-rotation. 4 record types |
| `segment.go` | ~240 | Key-value segment files with magic validation. Tombstone deletion. Scan with early stop |
| `index.go` | ~185 | Offset index with binary search. Timestamp queries. Truncation. Save/Load persistence |
| `compactor.go` | ~135 | Merges old segments. Deduplicates keys. Sorted write. Before/after stats |

### Protocol Layer (`pkg/protocol/`)
| File | Lines | Description |
|---|---|---|
| `frame.go` | ~120 | Binary frame: 12-byte header (magic 0xAC + CRC32). Read/Write with checksum verification |
| `command.go` | ~90 | 18 command types. String(), IsClientCommand(), RequiresPayload() classification |
| `codec.go` | ~250 | Encode/Decode for Publish, Subscribe, Ack, Error, Fetch, TopicName. Full bounds checking |

### Broker Core (`pkg/broker/`)
| File | Lines | Description |
|---|---|---|
| `broker.go` | ~175 | Central coordinator. Topic CRUD, Publish with router, Subscribe/Unsubscribe |
| `topic.go` | ~175 | Partitioned topics with FIFO queues. FNV1a partition selection. Fan-out. Retained messages |
| `router.go` | ~130 | Pattern matching: exact, single-level (*), multi-level (>). Route add/remove/match |

### Consumer Groups (`pkg/consumer/`)
| File | Lines | Description |
|---|---|---|
| `group.go` | ~175 | Consumer group. Round-robin partition rebalancing. Heartbeat. Member expiry |
| `offset.go` | ~130 | Per-group, per-partition offset tracking. Lag calculation. Group reset |

### Dead-Letter Queue (`pkg/dlq/`)
| File | Lines | Description |
|---|---|---|
| `deadletter.go` | ~170 | DLQ storage. Add, RetryOne, RetryAll, Purge, PurgeOlderThan. Topic search, reason stats |
| `retry.go` | ~175 | 4 backoff strategies: Fixed, Linear, Exponential, Jittered. RetryManager with sorted pending list |

### Metrics (`pkg/metrics/`)
| File | Lines | Description |
|---|---|---|
| `counter.go` | ~95 | Atomic Counter and Gauge with tags |
| `histogram.go` | ~190 | Histogram with buckets, percentiles, stddev. Snapshot |
| `registry.go` | ~130 | Central registry. Get-or-create. Snapshot. Reset |

### Server (`pkg/server/`)
| File | Lines | Description |
|---|---|---|
| `server.go` | ~150 | TCP listener. Accept loop. Per-connection goroutine. Idle reaper |
| `conn.go` | ~180 | Connection state. Atomic byte/request counters. Subscription tracking. ConnPool |
| `handler.go` | ~185 | Command dispatch for all protocol commands. Metrics integration |

### Client Library (`pkg/client/`)
| File | Lines | Description |
|---|---|---|
| `client.go` | ~150 | Full API: Connect, Ping, CreateTopic, Publish, Subscribe, etc. |
| `pool.go` | ~95 | Connection pool with LIFO reuse. Exhaustion detection |

### Entry Point
| File | Lines | Description |
|---|---|---|
| `cmd/arcticmq/main.go` | ~40 | Config → Broker → Server → Signal handler |

### Tests
| File | Lines | Description |
|---|---|---|
| `tests/integration_test.go` | ~300 | 10 end-to-end tests across all modules |
| `tests/benchmark_test.go` | ~120 | 11 benchmarks for core operations |

## Cross-Module Dependencies

```
message ← queue, broker, protocol, consumer, dlq, server, client
config  ← broker, server
queue   ← broker, delay queue integration
storage ← (standalone, used in integration tests)
protocol ← server, client
broker  ← server, client (via server)
consumer ← server handler
dlq     ← (standalone, used in integration tests)
metrics ← server handler
server  ← client
client  ← (top-level consumer)
```

**Key dependency chains:**
- Changing `message.Message` fields affects: queue, broker, protocol codec, consumer, dlq, server handler
- Changing `protocol.Frame` format affects: server, client, all network tests
- Changing `broker.Topic` partitioning affects: consumer group rebalancing, server handler

## Dockerfile

Located at `environment/Dockerfile`. Uses `golang:1.22.3-bookworm`.
Builds binary and runs all tests during image build.