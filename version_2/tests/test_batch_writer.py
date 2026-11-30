
import asyncio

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

    worker_task = asyncio.create_task(writer.run())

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
        await worker_task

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

    worker_task = asyncio.create_task(writer.run())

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
        await worker_task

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

    worker_task = asyncio.create_task(writer.run())

    # Request shutdown while trades are still pending.
    await writer.stop()

    # The worker must finish processing and flush the batch.
    await asyncio.wait_for(worker_task, timeout=2)

    assert len(db.inserted_batches) == 1
    assert len(db.inserted_batches[0]) == 2

    print("PASS: Graceful shutdown")


def test_batch_size_flush():
    run_async(async_test_batch_size_flush())


def test_time_based_flush():
    run_async(async_test_time_based_flush())


def test_graceful_shutdown():
    run_async(async_test_graceful_shutdown())
