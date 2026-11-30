# Real-Time Market Streaming POC — Version 3 Roadmap

**Status:** Planned  
**Roadmap established:** 30 November 2026  
**Repository:** `realtime-market-streaming-poc`  
**Planned Git branch:** `version-3`  
**Target directory:** `version_3/`

## 1. Objective

Version 3 will extend the real-time market streaming application by introducing a decoupled asynchronous producer-consumer architecture.

The objective is to separate Kraken market-data consumption from database persistence using an in-memory asynchronous queue.

This will demonstrate asynchronous event processing, buffering, batch consumption, backpressure management and graceful shutdown.

## 2. Architecture

Proposed data flow:

Kraken WebSocket API v2  
↓  
Asynchronous Market Data Consumer  
↓  
In-memory Asynchronous Queue  
↓  
Independent Asynchronous Batch Database Writer  
↓  
TimescaleDB

### Component responsibilities

**1. Kraken WebSocket Consumer**
- Connect to Kraken WebSocket API v2.
- Subscribe to selected market pairs.
- Receive and parse live trade messages.
- Validate trade records.
- Publish validated records to the in-memory queue.

**2. In-memory Asynchronous Queue**
- Decouple market-data reception from database persistence.
- Buffer incoming trade records.
- Support configurable queue capacity.
- Apply backpressure when the queue reaches capacity.
- Expose queue-depth information for monitoring.

**3. Asynchronous Batch Database Writer**
- Consume records independently from the queue.
- Accumulate records into configurable batches.
- Persist batches to TimescaleDB.
- Handle transient database errors and retries.
- Report successful, failed and duplicate records.

**4. TimescaleDB**
- Store persisted market trades.
- Retain the existing Version 1 schema where appropriate.
- Support comparison of ingestion and persistence performance.

## 3. Planned Engineering Capabilities

- Asynchronous producer-consumer architecture.
- Independent ingestion and persistence tasks.
- In-memory buffering.
- Configurable queue capacity.
- Backpressure management.
- Configurable batch size and flush interval.
- Graceful shutdown and queue draining.
- Database connection recovery.
- Queue-depth and ingestion monitoring.
- Data-integrity and failure-recovery testing.

## 4. Reliability Considerations

The in-memory queue is not durable.

If the application process terminates unexpectedly, records waiting in the queue may be lost.

Version 3 will document this limitation and test relevant failure scenarios. It will not claim guaranteed delivery or durable message recovery.

The separate RabbitMQ integration POC will explore broker-based buffering and message durability.

## 5. Version Comparison

| Version | Architecture | Primary focus |
|---|---|---|
| Version 1 | Kraken → synchronous database writer | Working real-time foundation |
| Version 2 | Asynchronous database writer with batch operations | Database performance and resilience |
| Version 3 | Kraken → async consumer → in-memory queue → batch writer | Decoupled event processing and backpressure |

## 6. Repository Strategy

Version 3 will remain in the existing GitHub repository.

Proposed structure:

```text
version_3/
├── collectors/
├── queue/
├── database/
├── tests/
└── benchmarks/
```

Version 3 will use a separate Git branch named `version-3`.

The Version 1 and Version 2 implementations will remain unchanged and serve as architectural and performance references.

A separate execution guide, `VERSION-3_PROJECT_EXECUTION_GUIDE.md`, will be maintained when implementation begins.

## 7. Scope Boundaries

- Version 3 will use Kraken WebSocket market data.
- TimescaleDB remains the persistence layer.
- An in-memory asynchronous queue will be used; RabbitMQ and Kafka are outside this version's scope.
- No unnecessary infrastructure or additional technologies will be introduced.
- Version 2 must be completed before Version 3 implementation begins.

## 8. Implementation Status

**Agreed and planned:**
- Version 3 architecture.
- In-memory queue approach.
- Producer-consumer separation.
- Batch persistence.
- Backpressure and graceful shutdown requirements.
- Separate branch and directory strategy.

**Not yet implemented:**
- Version 3 source code.
- Tests and benchmarks.
- Execution guide.
- Git branch and release tag.

**Release target:** To be determined after Version 2 is completed.