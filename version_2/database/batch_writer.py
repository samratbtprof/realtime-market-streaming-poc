
import asyncio
import logging
import psycopg

from .retry_handler import RetryHandler
from .workers.batch_worker import BatchWorker


# Configure logging for the batch writer.
logger = logging.getLogger("batch_writer")


class BatchWriter:
    """
    Consumes trades from an asynchronous queue and writes them
    to the database in batches.

    A batch is flushed when:
    1. The configured batch size is reached.
    2. The configured flush interval expires.

    BatchWorker manages the background task lifecycle, while
    BatchWriter remains responsible for batch processing.
    """

    def __init__(
        self,
        db_writer,
        trade_queue,
        batch_size=100,
        flush_interval=1.0
    ):
        # Reuse the asynchronous database writer.
        self.db = db_writer

        # Configure bounded retries for failed database operations.
        self.retry_handler = RetryHandler(
            max_attempts=5,
            initial_delay=1.0,
            max_delay=10.0,
            retry_exceptions=(
                psycopg.OperationalError,
                psycopg.InterfaceError
            )
        )

        # Shared queue populated by the market data collector.
        self.trade_queue = trade_queue

        # Maximum number of trades in one database batch.
        self.batch_size = batch_size

        # Maximum time to wait before flushing a partial batch.
        self.flush_interval = flush_interval

        self.batch = []

        # Signal used to request graceful shutdown of the processing loop.
        self.stop_event = asyncio.Event()

        # BatchWorker owns and supervises the background asyncio task.
        self.worker = BatchWorker(name="BatchWriter")

    def start(self):
        """
        Start the batch-processing worker.

        BatchWorker creates and owns the asyncio task. BatchWriter
        supplies the run() coroutine that performs the actual work.
        """

        self.worker.start(self.run)

    async def wait(self):
        """
        Wait for the background worker to complete.

        Any exception raised by the worker is propagated to the caller.
        """

        await self.worker.wait()

    @property
    def worker_state(self):
        """Expose the worker lifecycle state to the owning component."""

        return self.worker.state

    @property
    def is_running(self):
        """Indicate whether the background worker task is active."""

        return self.worker.is_running

    async def run(self):
        """
        Consume queued trades and write them in batches.

        The worker stops only after receiving a shutdown signal
        and processing all trades already present in the queue.
        """

        loop = asyncio.get_running_loop()

        # Establish the deadline for the first batch flush.
        next_flush_time = loop.time() + self.flush_interval

        while True:

            # Exit only when shutdown is requested and no queued
            # trades or pending batch records remain.
            if self.stop_event.is_set() and (
                self.trade_queue.empty() and not self.batch
            ):
                logger.info("Batch writer shutdown completed")
                break

            try:
                # Calculate time remaining before the next flush.
                remaining_time = max(
                    0,
                    next_flush_time - loop.time()
                )

                # Wait for a trade until the flush deadline.
                trade = await asyncio.wait_for(
                    self.trade_queue.get(),
                    timeout=remaining_time
                )

                self.batch.append(trade)

                # Mark the trade as consumed from the queue.
                self.trade_queue.task_done()

                # Flush when the batch reaches its size limit.
                if len(self.batch) >= self.batch_size:
                    await self.flush()

                    next_flush_time = (
                        loop.time() + self.flush_interval
                    )

            except asyncio.TimeoutError:

                # Flush a partial batch when the deadline expires.
                if self.batch:
                    await self.flush()

                next_flush_time = (
                    loop.time() + self.flush_interval
                )

        # Final safety flush before exiting.
        await self.flush()

    async def stop(self):
        """
        Request graceful shutdown of the batch worker.

        The run() method will process remaining queued trades
        and flush the final partial batch before exiting.

        This method does not cancel the background task.
        """

        logger.info("Batch writer shutdown requested")

        # Signal the processing loop to finish.
        self.stop_event.set()

        # Update the supervised worker's lifecycle state.
        self.worker.request_stop()

    async def write_batch(self):
        """
        Execute the database insertion for the current batch.

        This method contains only the database operation.
        RetryHandler controls how many times it is executed.
        """

        return await self.db.insert_trades(self.batch)

    async def flush(self):
        """Write the accumulated trades to the database with retry protection."""

        if not self.batch:
            return

        try:
            # The retry handler should retry only the database operation,
            # not the entire batch-processing loop. This ensures that a
            # failed batch remains intact while the worker stays
            # responsible for queue management.
            processed = await self.retry_handler.execute(
                self.write_batch
            )

            logger.info(
                "BATCH SAVED | Processed: %s",
                processed
            )

            # Clear the batch only after successful database insertion.
            self.batch = []

        except Exception:
            # Retain the batch if all retry attempts fail.
            logger.exception(
                "Batch database insertion failed after retry attempts"
            )
            raise
