# ArcticMQ

High-performance in-memory message broker written in Go.

## Features

- **Topic-based Pub/Sub** — publish messages to topics with fan-out to multiple subscribers
- **Consumer Groups** — partition-aware consumption with automatic rebalancing
- **Persistent Queues** — write-ahead log with segment-based storage and compaction
- **Dead-Letter Queues** — automatic retry with configurable backoff policies
- **Custom Binary Protocol** — efficient TCP wire protocol with framing and pipelining
- **Priority Queues** — messages with priority levels served via binary heap
- **Delay Queues** — schedule messages for future delivery using a timing wheel
- **Metrics & Monitoring** — built-in counters, histograms, and a metrics registry

## Architecture

```
┌─────────┐     ┌──────────┐     ┌─────────┐
│  Client  │────▶│  Server  │────▶│  Broker │
└─────────┘     └──────────┘     └────┬────┘
                                      │
                    ┌─────────────────┼─────────────────┐
                    ▼                 ▼                  ▼
              ┌──────────┐    ┌────────────┐    ┌────────────┐
              │  Topics  │    │  Consumer  │    │    DLQ     │
              │ + Queues │    │   Groups   │    │  + Retry   │
              └────┬─────┘    └────────────┘    └────────────┘
                   │
              ┌────▼─────┐
              │ Storage  │
              │  (WAL)   │
              └──────────┘
```

## Quick Start

```bash
# Build
go build -o arcticmq ./cmd/arcticmq

# Run
./arcticmq

# Run tests
go test ./...
```

## Project Structure

```
ArcticMQ/
├── cmd/arcticmq/       # Entry point
├── pkg/
│   ├── message/        # Core message types
│   ├── queue/          # Queue implementations (FIFO, priority, delay, ring buffer)
│   ├── storage/        # WAL, segments, indexing, compaction
│   ├── protocol/       # Binary wire protocol
│   ├── broker/         # Core broker logic, topics, routing
│   ├── consumer/       # Consumer groups, rebalancing
│   ├── dlq/            # Dead-letter queue, retry policies
│   ├── config/         # Configuration management
│   ├── metrics/        # Metrics collection and reporting
│   ├── server/         # TCP server, connection handling
│   └── client/         # Client library
└── tests/              # Integration tests and benchmarks
```

## License

MIT