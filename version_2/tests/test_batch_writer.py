
import asyncio
import psycopg

import pytest

from version_2.database.retry_handler import RetryHandler

from version_2.database.batch_writer import BatchWriter
from version_2.utils.asyncio_runner import run_async


class FakeDatabaseWriter:
    """
    Simulates the asynchronous database writer.

    Instead of inserting records into TimescaleDB, it stores
    submitted batches in memory for verification.
    """

    def __init__(self):
        self.inserted_batches = []

        # Signals when a batch has been submitted.
        self.batch_saved = asyncio.Event()

    async def insert_trades(self, trades):
        """Simulate a successful database batch insertion."""

        # Store a copy so later changes to the original batch
        # do not affect our test results.
        self.inserted_batches.append(list(trades))

        self.batch_saved.set()

        return len(trades)


async def async_test_batch_size_flush():
    """
    Verify that reaching the configured batch size
    triggers an immediate database write.
    """

    db = FakeDatabaseWriter()
    queue = asyncio.Queue()

    writer = BatchWriter(
        db_writer=db,
        trade_queue=queue,
        batch_size=3,
        flush_interval=0.5
    )

   # worker_task = asyncio.create_task(writer.run())
    writer.start()

    # Submit exactly three trades.
    for i in range(3):
        await queue.put({"trade_id": i})

    try:
        # Wait until the simulated database receives the batch.
        await asyncio.wait_for(
            db.batch_saved.wait(),
            timeout=2
        )

    finally:
        # Stop the worker and wait for clean completion.
        await writer.stop()
        await writer.wait()

    assert len(db.inserted_batches) == 1
    assert len(db.inserted_batches[0]) == 3

    print("PASS: Batch-size flushing")


async def async_test_time_based_flush():
    """
    Verify that a partially filled batch is written
    when the flush interval expires.
    """

    db = FakeDatabaseWriter()
    queue = asyncio.Queue()

    writer = BatchWriter(
        db_writer=db,
        trade_queue=queue,
        batch_size=100,
        flush_interval=0.2
    )

    writer.start()

    # Submit only one trade, below the batch-size threshold.
    await queue.put({"trade_id": 101})

    try:
        # The partial batch should be flushed within two seconds.
        await asyncio.wait_for(
            db.batch_saved.wait(),
            timeout=2
        )

    finally:
        await writer.stop()
        await writer.wait()

    assert len(db.inserted_batches) == 1
    assert len(db.inserted_batches[0]) == 1

    print("PASS: Time-based flushing")


async def async_test_graceful_shutdown():
    """
    Verify that shutdown processes queued trades
    and flushes the final partial batch.
    """

    db = FakeDatabaseWriter()
    queue = asyncio.Queue()

    writer = BatchWriter(
        db_writer=db,
        trade_queue=queue,
        batch_size=100,
        flush_interval=0.2
    )

    # Queue trades before starting the worker.
    await queue.put({"trade_id": 201})
    await queue.put({"trade_id": 202})

    writer.start()

    # Request shutdown while trades are still pending.
    await writer.stop()

    # The worker must finish processing and flush the batch.
    await asyncio.wait_for(writer.wait(), timeout=2)

    assert len(db.inserted_batches) == 1
    assert len(db.inserted_batches[0]) == 2

    print("PASS: Graceful shutdown")


def test_batch_size_flush():
    run_async(async_test_batch_size_flush())


def test_time_based_flush():
    run_async(async_test_time_based_flush())


def test_graceful_shutdown():
    run_async(async_test_graceful_shutdown())


async def async_test_batch_recovery_after_transient_failure():
    """
    Verify that BatchWriter recovers from a temporary database
    connection failure and successfully writes the retained batch.
    """

    class RecoveringDatabaseWriter:
        def __init__(self):
            self.attempts = 0
            self.inserted_batches = []

            self.batch_saved = asyncio.Event()

        async def insert_trades(self, trades):
            self.attempts += 1

            # Simulate a temporary database connection failure.
            if self.attempts == 1:
                raise psycopg.OperationalError(
                    "Simulated temporary database failure"
                )

            # The second attempt succeeds.
            self.inserted_batches.append(list(trades))
            self.batch_saved.set()

            return len(trades)

    db = RecoveringDatabaseWriter()
    queue = asyncio.Queue()

    writer = BatchWriter(
        db_writer=db,
        trade_queue=queue,
        batch_size=2,
        flush_interval=5.0
    )

    writer.start()

    try:
        # Submit two trades to trigger an immediate batch flush.
        await queue.put({"trade_id": 301})
        await queue.put({"trade_id": 302})

        # Wait for the successful database insertion.
        await asyncio.wait_for(
            db.batch_saved.wait(),
            timeout=5
        )

    finally:
        await writer.stop()
        await writer.wait()

    # Verify that the first attempt failed and the second succeeded.
    assert db.attempts == 2

    # Verify that the batch was inserted successfully.
    assert len(db.inserted_batches) == 1
    assert len(db.inserted_batches[0]) == 2

    # Verify that the successfully written batch was cleared.
    assert writer.batch == []

    print("PASS: Batch recovery after transient database failure")


def test_batch_recovery_after_transient_failure():
    run_async(async_test_batch_recovery_after_transient_failure())


async def async_test_batch_retained_after_retry_exhaustion():
    """
    Verify that a batch remains intact when all database
    retry attempts fail.
    """

    class UnavailableDatabaseWriter:
        def __init__(self):
            self.attempts = 0

        async def insert_trades(self, trades):
            self.attempts += 1

            raise psycopg.OperationalError(
                "Simulated persistent database failure"
            )

    db = UnavailableDatabaseWriter()
    queue = asyncio.Queue()

    writer = BatchWriter(
        db_writer=db,
        trade_queue=queue,
        batch_size=2,
        flush_interval=5.0
    )

    # Use short delays so the test completes quickly.
    writer.retry_handler = RetryHandler(
        max_attempts=5,
        initial_delay=0.01,
        max_delay=0.05,
        retry_exceptions=(
            psycopg.OperationalError,
            psycopg.InterfaceError
        )
    )

    # Simulate a batch waiting to be persisted.
    pending_batch = [
        {"trade_id": 401},
        {"trade_id": 402}
    ]

    writer.batch = list(pending_batch)

    # All five attempts should fail and propagate the final exception.
    with pytest.raises(psycopg.OperationalError):
        await writer.flush()

    # Verify exactly five database attempts occurred.
    assert db.attempts == 5

    # Verify that no records were removed from the pending batch.
    assert writer.batch == pending_batch

    print("PASS: Batch retained after retry exhaustion")


def test_batch_retained_after_retry_exhaustion():
    run_async(async_test_batch_retained_after_retry_exhaustion())



async def async_test_worker_failure_after_retry_exhaustion():
    """
    Verify that exhausted database retries cause the supervised
    BatchWorker to fail while retaining the pending batch.
    """

    class UnavailableDatabaseWriter:
        def __init__(self):
            self.attempts = 0

        async def insert_trades(self, trades):
            self.attempts += 1

            raise psycopg.OperationalError(
                "Simulated persistent database failure"
            )

    db = UnavailableDatabaseWriter()
    queue = asyncio.Queue()

    writer = BatchWriter(
        db_writer=db,
        trade_queue=queue,
        batch_size=2,
        flush_interval=5.0
    )

    # Use short retry delays to keep the test execution quick.
    writer.retry_handler = RetryHandler(
        max_attempts=5,
        initial_delay=0.01,
        max_delay=0.05,
        retry_exceptions=(
            psycopg.OperationalError,
            psycopg.InterfaceError
        )
    )

    pending_batch = [
        {"trade_id": 501},
        {"trade_id": 502}
    ]

    # Start the supervised worker.
    writer.start()

    # Submit enough trades to trigger a database flush.
    await queue.put(pending_batch[0])
    await queue.put(pending_batch[1])

    # The worker should propagate the final database failure.
    with pytest.raises(psycopg.OperationalError):
        await writer.wait()

    # Verify that all five retry attempts were executed.
    assert db.attempts == 5

    # Verify that the worker correctly reports failure.
    assert writer.worker_state.name == "FAILED"
    assert writer.is_running is False

    # Verify that the failed batch remains available in memory.
    assert writer.batch == pending_batch

    print("PASS: Worker failure after retry exhaustion")


def test_worker_failure_after_retry_exhaustion():
    run_async(async_test_worker_failure_after_retry_exhaustion())
