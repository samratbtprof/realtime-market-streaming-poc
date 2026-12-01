import asyncio
import json
import logging

from websockets.asyncio.client import connect

from version_2.database.async_db_writer import AsyncDatabaseWriter
from version_2.database.batch_writer import BatchWriter
from version_2.utils.asyncio_runner import run_async


# Kraken WebSocket API v2 endpoint.
KRAKEN_WS_URL = "wss://ws.kraken.com/v2"

# Trading pairs to collect.
SYMBOLS = ["BTC/USD", "ETH/USD"]

# Reconnection configuration.
RECONNECT_DELAY = 1
MAX_RECONNECT_DELAY = 30

# Batch processing configuration.
BATCH_SIZE = 100
BATCH_FLUSH_INTERVAL = 1.0

# Kraken trade subscription request.
SUBSCRIPTION = {
    "method": "subscribe",
    "params": {
        "channel": "trade",
        "symbol": SYMBOLS,
        "snapshot": True
    }
}


# Configure application logging.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("market_stream_db_async")


class MarketStreamCollector:
    """
    Collects live market trades from Kraken and forwards them
    to an asynchronous batch writer for database insertion.
    """

    def __init__(self):

        # Asynchronous database writer.
        self.db = AsyncDatabaseWriter()

        # Shared queue between the collector and batch worker.
        self.trade_queue = asyncio.Queue()

        # Create the independent batch-processing component.
        self.batch_writer = BatchWriter(
            db_writer=self.db,
            trade_queue=self.trade_queue,
            batch_size=BATCH_SIZE,
            flush_interval=BATCH_FLUSH_INTERVAL
        )

    async def process_message(self, raw_message):
        """
        Parse incoming Kraken messages and place individual
        trade records into the asynchronous queue.
        """

        try:
            message = json.loads(raw_message)

        except json.JSONDecodeError:
            logger.warning("Received invalid JSON message")
            return

        channel = message.get("channel")

        if channel == "trade":

            trades = message.get("data", [])
            event_type = message.get("type", "unknown")

            for trade in trades:

                # Map Kraken trade fields to our database schema.
                db_trade = {
                    "timestamp": trade.get("timestamp"),
                    "symbol": trade.get("symbol"),
                    "side": trade.get("side"),
                    "price": trade.get("price"),
                    "qty": trade.get("qty"),
                    "trade_id": trade.get("trade_id")
                }

                # Queue the trade instead of inserting it directly.
                await self.trade_queue.put(db_trade)

                # Display each received trade in the terminal.
                logger.info(
                    "TRADE | %s | %s | Price: %s | Qty: %s | Trade ID: %s",
                    db_trade["symbol"],
                    db_trade["side"],
                    db_trade["price"],
                    db_trade["qty"],
                    db_trade["trade_id"]
                )

        elif "status" in message:
            logger.info("Kraken response: %s", message)

        elif message.get("error"):
            logger.error("Kraken error: %s", message)

        elif channel == "heartbeat":
            logger.debug("Heartbeat received")

    async def _wait_for_batch_writer(self):
        """
        Monitor BatchWriter completion without taking ownership
        of its cancellation lifecycle.

        asyncio.shield() prevents cancellation of this monitoring
        coroutine from propagating to the actual BatchWriter task.
        """

        await asyncio.shield(self.batch_writer.wait())

    async def raise_if_worker_stopped(self, worker_monitor_task):
        """
        Detect whether the batch worker has completed unexpectedly.

        If the worker failed, propagate its original exception.
        If it stopped normally without a shutdown request, raise
        an explicit error because market-data collection cannot continue.
        """

        if worker_monitor_task.done():

            # Propagate the original worker exception, if one exists.
            await worker_monitor_task

            # Reaching this point means the worker stopped normally,
            # but the collector was not supposed to shut it down.
            raise RuntimeError(
                "Batch worker stopped unexpectedly. "
                "Market-data collection cannot continue."
            )

    async def stream(self):
        """
        Establish the Kraken WebSocket connection and continuously
        receive market data.

        The batch writer runs independently of the WebSocket loop.
        Its completion is monitored concurrently with WebSocket
        message reception, so worker failures are detected even
        when no market messages arrive.
        """

        reconnect_delay = RECONNECT_DELAY

        # Start the supervised batch worker.
        self.batch_writer.start()

        # Monitor BatchWriter through a shielded coroutine.
        # Cancelling this monitor will not cancel the actual worker.
        worker_monitor_task = asyncio.create_task(
            self._wait_for_batch_writer(),
            name="BatchWriterMonitor"
        )

        try:

            while True:

                try:
                    # Check the worker before attempting a connection.
                    await self.raise_if_worker_stopped(
                        worker_monitor_task
                    )

                    logger.info("Connecting to Kraken...")

                    # Establish the database connection.
                    await self.db.connect()

                    logger.info("TimescaleDB connection successful")

                    async with connect(
                        KRAKEN_WS_URL,
                        ping_interval=20,
                        ping_timeout=20,
                        close_timeout=10
                    ) as websocket:

                        logger.info("Connected to Kraken successfully")

                        # Subscribe to the selected trading pairs.
                        await websocket.send(json.dumps(SUBSCRIPTION))

                        logger.info(
                            "Trade subscription sent for: %s",
                            ", ".join(SYMBOLS)
                        )

                        # Continuously receive WebSocket messages.
                        while True:

                            # Create a task for the next WebSocket message.
                            receive_task = asyncio.create_task(
                                websocket.recv()
                            )

                            try:
                                # Wait until either a message arrives
                                # or the batch worker completes.
                                done, pending = await asyncio.wait(
                                    {
                                        receive_task,
                                        worker_monitor_task
                                    },
                                    return_when=asyncio.FIRST_COMPLETED
                                )

                                # Prioritise worker completion.
                                if worker_monitor_task in done:
                                    await self.raise_if_worker_stopped(
                                        worker_monitor_task
                                    )

                                # Retrieve the received WebSocket message.
                                raw_message = receive_task.result()

                            finally:
                                # Cancel and clean up the receive task
                                # if worker completion or cancellation
                                # interrupted the WebSocket wait.
                                if not receive_task.done():
                                    receive_task.cancel()

                                    await asyncio.gather(
                                        receive_task,
                                        return_exceptions=True
                                    )

                            # Process the incoming market data.
                            await self.process_message(raw_message)

                            # Reset reconnect delay after receiving data.
                            reconnect_delay = RECONNECT_DELAY

                except asyncio.CancelledError:
                    # Allow application cancellation to propagate.
                    raise

                except Exception:

                    # A completed worker is a fatal condition.
                    # Do not reconnect after a worker failure.
                    if worker_monitor_task.done():
                        await self.raise_if_worker_stopped(
                            worker_monitor_task
                        )

                    # Other connection or WebSocket errors can be retried.
                    logger.exception("Collector interrupted")

                logger.warning(
                    "Reconnecting in %s seconds...",
                    reconnect_delay
                )

                # Wait for either the reconnect delay or worker completion.
                # This also monitors worker health during reconnect backoff.
                reconnect_task = asyncio.create_task(
                    asyncio.sleep(reconnect_delay)
                )

                try:
                    done, pending = await asyncio.wait(
                        {
                            reconnect_task,
                            worker_monitor_task
                        },
                        return_when=asyncio.FIRST_COMPLETED
                    )

                    if worker_monitor_task in done:
                        await self.raise_if_worker_stopped(
                            worker_monitor_task
                        )

                finally:
                    # Clean up the reconnect timer if it is still pending.
                    if not reconnect_task.done():
                        reconnect_task.cancel()

                        await asyncio.gather(
                            reconnect_task,
                            return_exceptions=True
                        )

                # Exponential backoff, capped at the maximum delay.
                reconnect_delay = min(
                    reconnect_delay * 2,
                    MAX_RECONNECT_DELAY
                )

        finally:
            # Clean up only the monitoring task when the collector exits.
            # The shield protects the actual BatchWriter worker from
            # cancellation; close() remains responsible for stopping it.

            if not worker_monitor_task.done():
                worker_monitor_task.cancel()

            # Always retrieve the monitoring task's result or exception.
            # This prevents unhandled task-exception warnings.
            await asyncio.gather(
                worker_monitor_task,
                return_exceptions=True
            )

    async def close(self):
        """
        Gracefully stop the batch worker and close the database.

        Pending trades are processed and the final partial batch
        is flushed before the database connection is closed.
        """

        logger.info("Shutting down collector...")

        try:
            # Signal the batch worker to drain its queue and stop.
            await self.batch_writer.stop()

            # Wait for the supervised worker to finish.
            await self.batch_writer.wait()

            logger.info("Batch writer stopped successfully")

        finally:
            # Close the database even if the worker has failed.
            # This prevents a worker exception from skipping DB cleanup.
            await self.db.close()

            logger.info("Database connection closed")


async def main():
    """Application entry point."""

    collector = MarketStreamCollector()

    logger.info(
        "Starting Kraken Market Data Collector with TimescaleDB"
    )

    logger.info("Instruments: %s", ", ".join(SYMBOLS))

    try:
        await collector.stream()

    except KeyboardInterrupt:
        logger.info("Collector stopped by user")

    finally:
        await collector.close()


if __name__ == "__main__":

    try:
        # Use the Windows-compatible asynchronous event-loop runner.
        run_async(main())

    except KeyboardInterrupt:
        # asyncio.run() raises KeyboardInterrupt after task cleanup.
        logger.info("Collector stopped by user.")
