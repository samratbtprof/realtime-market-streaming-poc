# Version 2 — Execution Guide
## Real-Time Market Streaming POC

**Version:** 2.0
**Started:** 30 November 2026
**Git branch:** `version-2`
**Status:** Phase 3 completed and verified. Phase 4 Steps 1, 2 and 3 implemented and verified. Phase 4 Step 4 and any remaining fault-recovery work are pending. Phase 5 benchmarking and V1/V2 comparison completed; further performance optimisation remains pending.

---

## 1. Project Objective

Version 2 builds upon the completed Version 1 real-time market streaming POC.

The objective is to improve database write performance, application resilience, data integrity and overall throughput while preserving Version 1 as a stable reference implementation.

Version 2 will introduce asynchronous database operations, batch inserts, improved recovery mechanisms and systematic performance benchmarking.

## 2. Architectural Decision — Version Separation

**Decision: Maintain Version 1 and Version 2 source code separately within the same GitHub repository.**

The following principles have been agreed:

1. Version 1 source files will remain unchanged.
2. Version 2 implementation files will reside under the `version_2/` directory.
3. Version 2 may selectively reuse stable Version 1 components through Python imports.
4. New or substantially improved functionality will have separate Version 2 implementations.
5. Version 1 will remain the reference implementation for performance comparisons.
6. Version 2 will have its own execution guide, tests and benchmarks.
7. Both versions will use the same repository and database environment where appropriate, while keeping their implementations logically separate.

### Rationale

- Protect the completed and released Version 1 implementation.
- Make the evolution of the application visible at source-code level.
- Enable meaningful comparisons between synchronous and asynchronous implementations.
- Avoid unnecessary duplication by selectively reusing stable components.
- Avoid tight coupling between Version 2 and Version 1 implementation details.
- Improve repository clarity and maintainability.

### Git and Release Strategy

| Item | Version 1 | Version 2 |
|---|---|---|
| Git branch | `main` | `version-2` |
| Source code | Existing project directories | `version_2/` |
| Execution guide | `PROJECT_EXECUTION_GUIDE.md` | `VERSION-2_PROJECT_EXECUTION_GUIDE.md` |
| Release tag | `v1.0.0` | `v2.0.0` |

## 3. Directory Structure

The existing Version 1 directories and files will be preserved.

Version 2 will use the following structure:

```text
version_2/
├── collectors/
├── database/
├── tests/
├── benchmarks/
└── utils/
```

Additional modules and subdirectories may be introduced as implementation requirements become clear.

## 4. Implementation Roadmap

### Phase 3 — Asynchronous and Batch Database Operations

**Status: Completed and verified — 30 November 2026.**

Completed objectives:

- Designed and implemented the asynchronous database writer.
- Implemented asynchronous database connectivity and batch inserts.
- Implemented and tested the asynchronous batch worker.
- Integrated the batch worker with the Version 2 Kraken market-data collector.
- Verified live trade collection, database persistence, reconnect behaviour and graceful shutdown.
- Completed the initial automated batch-writer tests (3 passed).
- Completed the controlled Version 2 benchmark runs and compared throughput with the Version 1 baseline.

### 1. Implementation

Created `version_2/database/async_db_writer.py` with the `AsyncDatabaseWriter` class.

Implemented:

- Asynchronous database connection using `psycopg.AsyncConnection`.
- Reusable database connection.
- Batch insertion using `executemany()`.
- Transaction-based batch execution.
- Duplicate prevention using PostgreSQL `ON CONFLICT DO NOTHING`.
- Graceful database connection closure.

#### 2. Windows asynchronous event loop compatibility

Python on Windows uses a Proactor event loop by default, which is incompatible with Psycopg's asynchronous connection implementation.

Created:

`version_2/utils/asyncio_runner.py`

The utility uses `asyncio.SelectorEventLoop` on Windows and `asyncio.run()` on other platforms.

Verified successful asynchronous database connection and closure.

#### 3. Tests executed

| Test | Result |
|---|---|
| Asynchronous database connection | Passed |
| Database connection closure | Passed |
| Single batch insertion (100 records) | Passed |
| Repeated insertion of the same batch | Passed |
| Duplicate prevention | Passed |

Test file:

`version_2/database/test_async_batch_insert.py`

Execution command:

```powershell
.\.venv\Scripts\python.exe -m version_2.database.test_async_batch_insert
```

#### 4. Duplicate prevention verification

Submitted the same batch of 100 records twice within a single execution.

Database verification:

```sql
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT (time, symbol, trade_id)) AS distinct_keys
FROM market_trades
WHERE symbol = 'BENCHMARK/V2';
```

Verified result:

| Metric | Result |
|---|---:|
| First batch submitted | 100 |
| Second batch submitted | 100 |
| Total database rows | 100 |
| Distinct composite keys | 100 |
| Additional duplicate rows | 0 |

The unique constraint and `ON CONFLICT (time, symbol, trade_id) DO NOTHING` successfully prevented duplicate insertion.

#### 5. Implementation note

The current `insert_trades()` method returns `len(trades)`. Therefore, its return value represents the number of submitted records, not the number of newly inserted records.

Improving insertion-result reporting is a potential follow-up enhancement.

#### 6. Phase 3 progress

**Completed:**
- Implemented the asynchronous database writer using Psycopg.
- Verified asynchronous database connectivity and connection closure.
- Implemented batch insertion using `executemany` within a transaction.
- Verified duplicate prevention using the existing unique constraint.
- Confirmed Windows-compatible asynchronous execution using a selector event loop.

**Completed:**
- Integrated the asynchronous writer and batch worker with the Version 2 market-data collector.
- Verified live Kraken trade ingestion into the `telemetry` database.
- Verified automatic reconnect after a WebSocket connection reset.
- Verified graceful shutdown, final batch flush and database connection closure.
- Ran the batch-writer automated tests: `3 passed`.
- Completed three controlled 1,000-record V2 benchmark runs and compared throughput with V1.

**Implementation note:** `AsyncDatabaseWriter.insert_trades()` currently returns the number of submitted records (`len(trades)`), not the number of newly inserted rows. The benchmark uses unique generated trade IDs, and database counts were independently verified.


### Phase 4 — Resilience, Recovery and Data Integrity

**Status: In Progress — Steps 1, 2 and 3 implemented and verified.**

Completed:
- Implemented database connection recovery after database-side interruptions.
- Tested interrupted database connections and verified successful recovery.
- Verified data integrity following a recovered batch insertion.
- Implemented configurable retry/backoff handling for transient batch-write failures.
- Verified that a pending batch is retained after retry exhaustion.
- Implemented BatchWorker lifecycle management and integrated it with BatchWriter.
- Implemented collector-level worker-failure monitoring.
- Verified graceful worker shutdown, pending queue processing and final batch flushing.
- Verified database cleanup when worker shutdown raises an exception.
- Corrected monitor cancellation handling so cancellation of the collector's monitor does not propagate to the actual BatchWriter worker.
- Completed the expanded Version 2 automated test suite: 23 passed.

Remaining objectives:
- Verify graceful shutdown when the database remains unavailable.
- Evaluate whether durable pending-batch recovery is required.
- Improve duplicate-insertion reporting where useful.
- Extend fault-recovery testing to additional failure scenarios.


### Step 1: Database Connection Recovery

**Status: Implemented and verified**

#### 1. Objective

Improve the asynchronous database writer so that it can recover from a database connection failure without requiring the application to restart.

Previously, the writer reused an existing connection and only established a new connection when the connection was missing or explicitly closed.

This was insufficient when PostgreSQL terminated an existing backend unexpectedly.

#### 2. Implementation

File: `version_2/database/async_db_writer.py`

Changes:

- Added Python logging.
- Improved the `connect()` method to establish a new connection when the existing connection is missing or closed.
- Added connection-failure handling to `insert_trades()`.
- Added a maximum of two insertion attempts:
  - Attempt 1: Normal batch insertion.
  - Attempt 2: Reconnect and retry after a connection-related failure.
- Added handling for `psycopg.OperationalError` and `psycopg.InterfaceError`.
- Discarded the unusable connection before retrying.
- Preserved the original batch for the retry.
- Propagated the exception if the retry also fails.

The existing SQL duplicate-protection mechanism remains unchanged:

`ON CONFLICT (time, symbol, trade_id) DO NOTHING`

This protects against duplicate records when the same batch is submitted again.

#### 3. Connection lifecycle test

File: `version_2/database/test_async_connection.py`

Command:

```powershell
.\.venv\Scripts\python.exe -m version_2.database.test_async_connection
```

Verified scenarios:

1. Initial asynchronous connection.
2. Reuse of an existing connection.
3. Reconnection after explicitly closing the existing connection.

Result: All three tests passed.

#### 4. Database outage and recovery test

File: `version_2/database/test_connection_recovery.py`

Objective:

Simulate an unexpected PostgreSQL backend termination while the Python application is still running.

Test procedure:

1. Establish the writer database connection.
2. Retrieve the writer's PostgreSQL backend PID using `SELECT pg_backend_pid()`.
3. Open a separate administrative database connection.
4. Terminate the writer backend using `pg_terminate_backend()`.
5. Attempt to insert a new trade using the writer.
6. Verify that the connection failure is detected.
7. Verify that a new database connection is established.
8. Verify that the batch retry succeeds.
9. Verify that exactly one record is persisted.

Compilation command:

```powershell
.\.venv\Scripts\python.exe -m py_compile .\version_2\database\test_connection_recovery.py
```

Execution command:

```powershell
.\.venv\Scripts\python.exe -m version_2.database.test_connection_recovery
```

Actual test result — 1 December 2026:

- Initial connection: Successful.
- PostgreSQL backend PID: 1039.
- Backend termination: Successful.
- First insertion attempt: Failed as expected.
- PostgreSQL exception: `psycopg.errors.AdminShutdown`.
- Recovery connection: Successful.
- Second insertion attempt: Successful.
- Records submitted: 1.
- Database integrity verification: Exactly one record persisted.

Result: PASSED.

#### 5. Technical observations and limitations

- The current retry mechanism allows one retry after the initial attempt.
- It handles `OperationalError` and `InterfaceError`; it does not retry arbitrary SQL or data errors.
- The retry is performed using a fresh database connection.
- The unique constraint and `ON CONFLICT DO NOTHING` provide duplicate protection.
- This test verifies recovery from backend termination, not every possible network failure.
- If both attempts fail, the exception propagates to the calling application.
- The batch is retained by the caller if the insertion fails, but durable recovery across application crashes is not provided.

#### 6. Phase 4 progress

Completed and verified:
- Connection reuse.
- Reconnection after explicit connection closure.
- Recovery after PostgreSQL backend termination.
- Successful batch retry.
- Duplicate-safe persistence of the recovered trade.

Remaining:
- Transient database failure handling.
- Batch writer retry and worker survival.
- Graceful shutdown during database unavailability.
- Additional data-integrity and recovery tests.


### Step 2: BatchWriter Retry Resilience

**Status: Implemented and verified**

#### 1. Objective

Ensure that transient database write failures do not immediately terminate the batch-processing worker, and that a batch is not discarded when database retries are exhausted.

#### 2. Implementation

Files:
- `version_2/database/retry_handler.py`
- `version_2/database/batch_writer.py`

Implemented a reusable retry handler with configurable retry attempts and exponential backoff.

The BatchWriter invokes the retry handler when flushing a batch. The batch is cleared only after the database write succeeds. If retry attempts are exhausted, the exception is propagated and the batch remains in memory for failure handling.

#### 3. Verified behaviour

- A database write that succeeds immediately completes normally.
- A transient write failure can be retried and subsequently succeed.
- A non-retryable exception is propagated without repeated attempts.
- Retry exhaustion propagates the final failure.
- The failed batch remains available in the BatchWriter rather than being cleared.

#### 4. Retry configuration and interaction

The BatchWriter retry policy is configured with:
- Maximum attempts: 5
- Initial delay: 1 second
- Maximum delay: 10 seconds
- Retryable database exceptions: `psycopg.OperationalError` and `psycopg.InterfaceError`

`AsyncDatabaseWriter.insert_trades()` independently performs up to two insertion attempts for connection-related failures. Therefore, the BatchWriter retry policy can invoke an operation that itself performs an internal retry. This layered behaviour is documented for later retry-policy tuning.

#### 5. Verification

The BatchWriter and RetryHandler tests are included in the expanded Version 2 suite.

Verified scenarios include:
- Batch-size-triggered flush.
- Time-based flush.
- Graceful shutdown and final flush.
- Recovery after a transient write failure.
- Retention of a batch after retry exhaustion.
- Worker failure after retry exhaustion.
- Retry exhaustion and non-retryable exception handling.

The full suite result after Phase 4 Step 3 changes is recorded in Step 3 below.

#### 6. Limitations

- Retaining a batch in memory does not provide durable recovery if the application process crashes.
- A failed worker is not automatically restarted.
- Graceful shutdown during a prolonged database outage remains to be verified.


### Step 3: Worker Lifecycle and Collector Fault Handling

**Date:** 1 December 2026
**Status:** Implemented and verified — complete Version 2 automated test suite: 23 passed.

#### 1. Objective

Introduce explicit lifecycle management for the background batch worker and ensure that failures in the database-writing worker are detected and propagated by the market-data collector. The collector must not continue receiving market data while its persistence worker has silently stopped.

#### 2. BatchWorker implementation

File: `version_2/database/workers/batch_worker.py`

Implemented a dedicated `BatchWorker` to own and supervise the asynchronous worker task.

Lifecycle states:

| State | Meaning |
|---|---|
| `CREATED` | Worker has not been started |
| `RUNNING` | Worker task is active |
| `STOPPING` | Graceful shutdown has been requested |
| `STOPPED` | Worker completed or was intentionally stopped |
| `FAILED` | Worker terminated because of an exception or unexpected cancellation |

Implemented capabilities:
- Start the worker using a coroutine factory.
- Prevent starting the same worker more than once.
- Request graceful stop.
- Await worker completion and propagate the original worker exception.
- Distinguish intentional cancellation from unexpected cancellation.
- Expose the supervised task and running status for lifecycle coordination.
- Close unscheduled work and wrapper coroutines if task creation fails, avoiding unawaited-coroutine warnings.

The worker does not automatically restart after failure. Restart policy remains a separate design decision rather than being hidden inside the lifecycle component.

#### 3. BatchWriter integration

File: `version_2/database/batch_writer.py`

Integrated `BatchWorker` into `BatchWriter` while keeping responsibilities separated:
- `BatchWorker` owns and supervises the asyncio task and lifecycle state.
- `BatchWriter` owns the queue, in-memory batch, flush logic and retry invocation.
- `BatchWriter.start()` starts the worker using its `run()` coroutine.
- `BatchWriter.stop()` requests shutdown and signals the worker to drain pending work.
- `BatchWriter.wait()` waits for the worker and propagates failure.
- Worker state and running status are exposed through read-only properties.

The worker flushes when the configured batch size is reached or the flush interval expires. During graceful shutdown it processes queued trades, flushes the final partial batch and exits.

#### 4. Collector supervision and failure propagation

File: `version_2/collectors/market_stream_db_async.py`

The collector now monitors the BatchWriter worker while the WebSocket stream is active.

Implemented behaviour:
- Starts the batch writer and creates a monitoring task that awaits `batch_writer.wait()`.
- Checks worker health before reconnecting, during WebSocket receive and during reconnect backoff.
- Uses `raise_if_worker_stopped()` to propagate the original worker exception or report unexpected normal termination.
- Waits for either a WebSocket receive operation or worker-monitor completion. This allows worker failure to be detected even while the WebSocket is idle.
- Cleans up the receive task and monitoring task when the collector exits.
- Uses a shielded monitoring coroutine (`asyncio.shield()`) so cancelling the collector's monitor does not propagate cancellation to the actual BatchWriter worker.

#### 5. Monitor cancellation correction

During review, a lifecycle issue was identified in the original monitor cleanup.

The monitor task awaited `batch_writer.wait()`, which in turn awaited the actual worker task. Cancelling the monitor could therefore propagate cancellation through the await chain and cancel the BatchWriter worker. That would interfere with the intended graceful shutdown sequence.

Correction:
- Added `_wait_for_batch_writer()` as a separate monitoring coroutine.
- Wrapped the awaited `batch_writer.wait()` call with `asyncio.shield()`.
- Retained cancellation and gathering of the monitor task during collector cleanup.
- The shield ensures that cancellation of the monitor does not cancel the underlying worker. `close()` remains responsible for requesting and awaiting the worker's graceful shutdown.

This separates monitor-task cleanup from the actual worker lifecycle.

#### 6. Graceful shutdown and cleanup

The intended shutdown sequence is:
1. The collector exits its stream loop.
2. The monitoring task is cancelled and gathered. Its cancellation is shielded from the actual worker.
3. `close()` requests BatchWriter shutdown.
4. The worker drains queued trades and flushes the remaining batch.
5. The collector awaits worker completion and propagates any worker failure.
6. The database connection is closed in the collector cleanup path, including when worker shutdown raises an exception.

The worker may remain asleep until the configured flush interval when waiting on an empty queue; shutdown is therefore not guaranteed to wake it immediately.

#### 7. Automated tests

Added or extended tests in:
- `version_2/tests/test_batch_worker.py`
- `version_2/tests/test_batch_writer.py`
- `version_2/tests/test_market_stream_collector.py`
- `version_2/tests/test_retry_handler.py`

BatchWorker tests cover initial state, successful completion, exception propagation, graceful stop, intentional and unexpected cancellation, duplicate start prevention, and waiting before start.

BatchWriter tests cover batch-size flush, time-based flush, graceful shutdown, recovery after transient failure, retention after retry exhaustion, and worker failure after retry exhaustion.

Collector tests cover worker exception propagation, unexpected normal worker termination, detection of worker failure while WebSocket receive is idle, graceful shutdown ordering, and database closure when worker shutdown fails.

RetryHandler tests cover immediate success, success after retries, retry exhaustion, and non-retryable exceptions.

#### 8. Verification commands

Run from the repository root in PowerShell:

```powershell
.\.venv\Scripts\python.exe -m py_compile version_2/collectors/market_stream_db_async.py version_2/database/workers/batch_worker.py version_2/database/batch_writer.py
.\.venv\Scripts\python.exe -m pytest version_2/tests/test_batch_worker.py -v
.\.venv\Scripts\python.exe -m pytest version_2/tests/test_market_stream_collector.py -v
.\.venv\Scripts\python.exe -m pytest version_2/tests/ -v
```

Actual verification result — 1 December 2026:
- Python compilation completed successfully.
- Focused BatchWorker suite: 8 passed.
- Focused MarketStreamCollector suite: 5 passed.
- Full Version 2 test suite collected 23 tests.
- BatchWorker: 8 passed.
- BatchWriter: 6 passed.
- MarketStreamCollector: 5 passed.
- RetryHandler: 4 passed.
- Overall result: **23 passed, 0 failed**.

The tests use controlled mocks for database and WebSocket failure scenarios where appropriate. They verify the relevant application behaviour but do not constitute a live end-to-end test of every prolonged database-outage scenario.

#### 9. Technical observations and limitations

- Automatic worker restart is not implemented.
- A batch is retained in memory after retry exhaustion, but it is not durably persisted across an application crash.
- `queue.task_done()` is called when a trade is moved into the in-memory batch, not after database persistence. Consequently, `queue.join()` alone is not proof that all trades have been committed to the database.
- When the worker is blocked waiting for queue input, shutdown may take up to the configured flush interval to be observed.
- `AsyncDatabaseWriter.insert_trades()` performs its own two-attempt connection retry, while the BatchWriter RetryHandler can retry the batch operation up to five times. In a persistent connection-failure scenario, this layering can result in multiple underlying connection attempts; this should be considered when tuning retry policy.
- Graceful shutdown during a prolonged database outage remains to be tested against the actual database environment.
- The collector monitor is protected with `asyncio.shield()` so monitor cancellation does not cancel the worker. This correction is covered by the updated collector test suite, but a prolonged live database-outage shutdown test is still pending.

#### 10. Phase 4 progress

Completed and verified:
- Database connection recovery after PostgreSQL backend termination.
- BatchWriter retry resilience and retention of failed batches in memory.
- BatchWorker lifecycle management and task supervision.
- BatchWriter integration and graceful queue/batch draining.
- Collector monitoring and propagation of worker failures.
- Detection of worker failure while WebSocket receive is idle.
- Shielded monitor cancellation and collector cleanup.
- Full automated test suite: 23 passed.

Remaining:
- Verify graceful shutdown when the database remains unavailable.
- Decide whether durable pending-batch recovery is required.
- Extend fault-recovery and data-integrity testing as needed.


### Phase 5 — Throughput Benchmarking and Optimisation

**Status: Benchmarking and V1/V2 comparison completed; further optimisation remains pending.**

Completed:

- Established a repeatable synthetic benchmark workload.
- Used the Version 1 three-run benchmark as the reference baseline.
- Measured Version 2 asynchronous batch performance in three 1,000-record runs.
- Compared throughput and total execution time.
- Verified the resulting benchmark records in TimescaleDB.

Remaining:

- Review possible bottlenecks and decide whether further optimisation is justified.
- If changes are made, rerun the same benchmark to measure their effect.
- Document any additional optimisation and final results.

## 5. Technology and Architecture Principles

The existing technology foundation will be retained wherever appropriate:

- Python
- Kraken WebSocket API v2
- TimescaleDB (PostgreSQL)
- Psycopg
- Docker
- Grafana

Additional dependencies will be evaluated only when required.

Design principles:

- Keep the architecture pragmatic.
- Avoid introducing unnecessary infrastructure.
- Prefer measurable improvements over theoretical optimisation.
- Preserve data integrity and idempotent insertion behaviour.
- Keep Version 1 available as a working comparison.
- Document implementation decisions and verification results.

## 6. Progress and Milestone Tracking

| Date | Milestone | Verification |
|---|---|---|
| 30-Nov-2026 | Windows-compatible asynchronous event-loop runner implemented | Python compilation successful |
| 30-Nov-2026 | Asynchronous database connection and closure tested | Connection successful; closure confirmed |
| 30-Nov-2026 | Asynchronous batch database writer implemented | Batch insertion executed successfully |
| 30-Nov-2026 | Duplicate-handling test completed | 100 submitted twice; database contains 100 distinct records |
| 30-Nov-2026 | Batch-writer automated tests | 3 tests passed: batch-size flush, time-based flush and graceful shutdown |
| 30-Nov-2026 | Version 2 live collector integration | Kraken trades persisted to `telemetry`; reconnect and graceful shutdown observed |
| 30-Nov-2026 | Version 2 three-run benchmark | 1,000 records per run; average 747.24 records/sec |
| 30-Nov-2026 | Version 2 benchmark persistence check | `BENCHMARK/V2`: 3,200 rows and 3,200 distinct trade IDs |
| 01-Dec-2026 | Database connection recovery after PostgreSQL backend termination | Reconnection and retry successful; exactly one record persisted |
| 01-Dec-2026 | BatchWriter retry resilience | Transient failure recovery and batch retention after retry exhaustion verified |
| 01-Dec-2026 | BatchWorker lifecycle and collector fault handling | BatchWorker integration, collector supervision and graceful shutdown tests; full V2 suite: 23 passed |
| 01-Dec-2026 | Shielded collector monitor cleanup | Focused collector tests: 5 passed; full V2 suite: 23 passed |

### Completed

| Date | Activity | Status |
|---|---|---|
| 30-Nov-2026 | Version 1.0.0 confirmed as completed baseline | Completed |
| 30-Nov-2026 | Created Git branch `version-2` | Completed |
| 30-Nov-2026 | Created `version_2/collectors/` | Completed |
| 30-Nov-2026 | Created `version_2/database/` | Completed |
| 30-Nov-2026 | Created `version_2/tests/` | Completed |
| 30-Nov-2026 | Created `version_2/benchmarks/` | Completed |
| 30-Nov-2026 | Created `version_2/utils/` | Completed |
| 30-Nov-2026 | Agreed source-code separation architecture | Completed |
| 01-Dec-2026 | Implemented and tested Phase 4 Steps 1–3 | Completed; 23 automated tests passed |

### Milestone — Version 1 Synchronous Database Benchmark (Initial)

**Date:** 30 November 2026
**Status:** Initial benchmark completed and database persistence verified.

#### Benchmark environment
- Database: `market_benchmark`
- Database engine: TimescaleDB 2.32.1
- Database table: `market_trades`
- Writer: Existing Version 1 `database.db_writer_reusable.DatabaseWriter`
- Write pattern: One INSERT and COMMIT per trade
- Data source: Synthetic benchmark records
- Version 1 source code: Unmodified

#### Benchmark results

| Metric | 100 records | 1,000 records |
|---|---:|---:|
| Execution time | 4.9138 sec | 44.9071 sec |
| Throughput | 20.35 records/sec | 22.27 records/sec |
| Average insert latency | 49.1304 ms | 44.9001 ms |
| P95 insert latency | 62.6900 ms | 77.5259 ms |

#### Verification
- First run: 100 records persisted.
- Second run: 1,000 records persisted.
- Final database count: 1,100 records.
- Database count verified using SQL.
- Unique trade IDs generated for separate benchmark runs.

#### Initial observations
- Throughput was relatively consistent across both runs.
- Average latency decreased slightly in the larger run.
- P95 latency increased in the larger run.
- These results are preliminary and are not yet a definitive performance baseline.

#### Implementation files
- `version_2/benchmarks/benchmark_v1_sync.py`

#### Follow-up

- The three-run Version 1 baseline is documented in the next milestone.
- Version 2 asynchronous batch-writing performance comparison remains pending.

### Version 1 Synchronous Benchmark — Three-Run Baseline

**Date:** 30 November 2026
**Status:** Completed; database persistence verified.

#### Benchmark configuration

- Database: `market_benchmark`
- Database engine: TimescaleDB 2.32.1
- Writer: Version 1 `DatabaseWriter`
- Write pattern: One INSERT and COMMIT per trade
- Data source: Synthetic records
- Records per measured run: 1,000
- Number of measured runs: 3
- Initial 100-record test: Excluded from the three-run baseline
- Version 1 source code: Unmodified

#### Three-run results

| Metric | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| Execution time | 44.9071 sec | 43.4954 sec | 45.6703 sec |
| Throughput | 22.27 records/sec | 22.99 records/sec | 21.90 records/sec |
| Average insert latency | 44.9001 ms | 43.4896 ms | 45.6622 ms |
| P95 insert latency | 77.5259 ms | 79.2360 ms | 66.5916 ms |

#### Preliminary baseline averages

| Metric | Average |
|---|---:|
| Execution time | 44.6909 sec |
| Throughput | 22.39 records/sec |
| Average insert latency | 44.6840 ms |
| P95 insert latency | 74.4512 ms |

#### Database verification

- Initial 100-record test persisted successfully.
- Three subsequent runs each inserted 1,000 records.
- Final database count: 3,100 records.
- Count verified using SQL against `market_benchmark`.

#### Observations

- Throughput remained relatively consistent across three runs.
- Average insert latency remained around 44.7 ms.
- P95 latency varied between approximately 66.6 ms and 79.2 ms.
- Each insert includes an individual database commit.
- Initial connection establishment is excluded from the timed benchmark.

These results form the preliminary Version 1 reference baseline for comparison with Version 2 asynchronous batch writing. Results are specific to the current test environment.

#### Benchmark commands

Run from the repository root in PowerShell:

```powershell
.\.venv\Scripts\python.exe -m py_compile .\version_2\benchmarks\benchmark_v2_async.py
.\.venv\Scripts\python.exe -m version_2.benchmarks.benchmark_v2_async --records 100 --batch-size 20
.\.venv\Scripts\python.exe -m version_2.benchmarks.benchmark_v2_async --records 1000 --batch-size 100
```

The 100-record run was a preliminary smoke test and is excluded from the three-run formal benchmark average. The 1,000-record command was executed three times.

#### Version 2 three-run results

| Metric | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| Records processed | 1,000 | 1,000 | 1,000 |
| Batch size | 100 | 100 | 100 |
| Number of batches | 10 | 10 | 10 |
| Execution time | 1.3112 sec | 1.3589 sec | 1.3456 sec |
| Throughput | 762.67 records/sec | 735.90 records/sec | 743.15 records/sec |
| Average batch latency | 131.1143 ms | 135.8852 ms | 134.5596 ms |
| P95 batch latency | 176.9309 ms | 220.7693 ms | 191.8060 ms |
| Amortized time per record | 1.3112 ms | 1.3589 ms | 1.3456 ms |

#### Version 2 three-run averages

| Metric | Average |
|---|---:|
| Execution time | 1.3386 sec |
| Throughput | 747.24 records/sec |
| Average batch latency | 133.8530 ms |
| Mean of the three P95 batch-latency samples | 196.5021 ms |
| Amortized time per record | 1.3386 ms |

The mean P95 value above is the arithmetic mean of the three run-level P95 values; it is not a pooled P95 percentile across all batches.

#### Database persistence verification

Database: `market_benchmark`

Connection command:

```powershell
docker exec -it timescaledb psql -U postgres -d market_benchmark
```

Verification SQL:

```sql
SELECT
    symbol,
    COUNT(*) AS total_records,
    COUNT(DISTINCT trade_id) AS distinct_trade_ids
FROM market_trades
WHERE symbol = 'BENCHMARK/V2'
GROUP BY symbol;
```

Verified result after the three formal runs:

| Symbol | Total records | Distinct trade IDs |
|---|---:|---:|
| BENCHMARK/V2 | 3,200 | 3,200 |

The 3,200 rows comprise 200 records from earlier V2 tests and the three formal benchmark runs (3,000 records). All trade IDs were distinct.

#### V1 versus V2 comparison

| Metric | V1 synchronous baseline | V2 asynchronous batch |
|---|---:|---:|
| Average throughput | 22.39 records/sec | 747.24 records/sec |
| Average execution time per 1,000 records | 44.6909 sec | 1.3386 sec |

V2 measured approximately **33.37 times the V1 throughput**, with approximately **97.00% lower execution time** for the 1,000-record workload in this test environment.

**Latency comparison caveat:** V1 measures per-record insert latency, while V2 measures per-batch latency (100 records per batch). Their average and P95 latency values are not directly comparable. Throughput and total execution time are the more appropriate comparison metrics.

These results are specific to the current local environment and should not be interpreted as production capacity or as proof of a particular events-per-minute target.

### Pending

- Complete remaining Phase 4 fault-recovery testing, particularly graceful shutdown during database unavailability.
- Continue Phase 5 bottleneck analysis and performance optimisation where justified by measurements.
- Complete final documentation review and Git commit.
- Push and release tagging when explicitly approved.

## 7. Implementation and Verification Log

For every meaningful milestone, record:

- Date
- Files created or modified
- Commands executed
- Architectural decisions
- Tests performed
- Actual verification results
- Issues encountered and resolutions

Only verified work should be marked completed.


### Additional Phase 3 execution commands

Commands were executed from the repository root using PowerShell.

Install the test dependency:

```powershell
.\.venv\Scripts\python.exe -m pip install pytest
```

Compile and run the batch-writer tests:

```powershell
.\.venv\Scripts\python.exe -m py_compile .\version_2\tests\test_batch_writer.py
.\.venv\Scripts\python.exe -m pytest .\version_2\tests\test_batch_writer.py -v
.\.venv\Scripts\python.exe -m pytest .\version_2\tests\test_batch_writer.py
```

Verified result: `3 passed` (batch-size flush, time-based flush and graceful shutdown).

Compile and run the asynchronous market collector:

```powershell
.\.venv\Scripts\python.exe -m py_compile .\version_2\collectors\market_stream_db_async.py
.\.venv\Scripts\python.exe -m version_2.collectors.market_stream_db_async
```

The collector was run against the live Kraken WebSocket feed. A WebSocket reset was observed during the test; the collector reconnected and resumed receiving trades. On Ctrl+C, the batch writer flushed pending trades, stopped, and the database connection closed cleanly.

Live database verification used:

```powershell
docker exec -it timescaledb psql -U postgres -d telemetry
```

```sql
SELECT
    symbol,
    COUNT(*) AS total_trades,
    MIN(time) AS first_trade,
    MAX(time) AS latest_trade
FROM market_trades
WHERE symbol IN ('BTC/USD', 'ETH/USD')
GROUP BY symbol
ORDER BY symbol;
```

The live collector uses the `telemetry` database from the local environment configuration. Synthetic benchmark records use the separate `market_benchmark` database. Do not share `.env` credentials when documenting or troubleshooting.

## 8. Important Project Boundaries

- Version 1 remains the stable baseline released as `v1.0.0`.
- Version 2 development takes place on the `version-2` branch.
- Version 1 source files must not be modified as part of Version 2 implementation.
- The separate RabbitMQ integration POC is outside the scope of this repository's Version 2 implementation roadmap.
- No future functionality should be marked completed until implemented and verified.
