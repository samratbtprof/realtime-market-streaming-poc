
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

        # Reference to the background batch worker task.
        self.batch_writer_task = None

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

    async def stream(self):
        """
        Establish the Kraken WebSocket connection and continuously
        receive market data.

        The batch writer runs independently of the WebSocket loop.
        """

        reconnect_delay = RECONNECT_DELAY

        # Start the batch worker only once.
        self.batch_writer_task = asyncio.create_task(
            self.batch_writer.run()
        )

        while True:

            try:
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

                    # Process incoming WebSocket messages.
                    async for raw_message in websocket:

                        await self.process_message(raw_message)

                        # Reset reconnect delay after receiving data.
                        reconnect_delay = RECONNECT_DELAY

            except asyncio.CancelledError:
                # Allow application cancellation to propagate.
                raise

            except Exception:
                logger.exception("Collector interrupted")

            logger.warning(
                "Reconnecting in %s seconds...",
                reconnect_delay
            )

            await asyncio.sleep(reconnect_delay)

            # Exponential backoff, capped at the maximum delay.
            reconnect_delay = min(
                reconnect_delay * 2,
                MAX_RECONNECT_DELAY
            )

    async def close(self):
        """
        Gracefully stop the batch worker and close the database.

        Pending trades are processed and the final partial batch
        is flushed before the database connection is closed.
        """

        logger.info("Shutting down collector...")

        if self.batch_writer_task is not None:

            # Signal the batch worker to finish processing.
            await self.batch_writer.stop()

            # Wait for the worker to process queued trades,
            # flush its final batch and exit.
            await self.batch_writer_task

            logger.info("Batch writer stopped successfully")

        # Close the database connection after all writes finish.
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
