
import asyncio
import json
import logging

from websockets.asyncio.client import connect
from database.db_writer_reusable import DatabaseWriter

KRAKEN_WS_URL = "wss://ws.kraken.com/v2"

SYMBOLS = ["BTC/USD", "ETH/USD"]

RECONNECT_DELAY = 1
MAX_RECONNECT_DELAY = 30

SUBSCRIPTION = {
    "method": "subscribe",
    "params": {
        "channel": "trade",
        "symbol": SYMBOLS,
        "snapshot": True
    }
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("market_stream_db")


class MarketStreamCollector:

    def __init__(self):
        self.db = DatabaseWriter()

    async def process_message(self, raw_message):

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

                db_trade = {
                    "timestamp": trade.get("timestamp"),
                    "symbol": trade.get("symbol"),
                    "side": trade.get("side"),
                    "price": trade.get("price"),
                    "qty": trade.get("qty"),
                    "trade_id": trade.get("trade_id")
                }

                try:
                    self.db.insert_trade(db_trade)

                    logger.info(
                        "SAVED | %s | %s | %s | Price: %s | Qty: %s | Trade ID: %s",
                        event_type,
                        db_trade["symbol"],
                        db_trade["side"],
                        db_trade["price"],
                        db_trade["qty"],
                        db_trade["trade_id"]
                    )

                except Exception:
                    logger.exception(
                        "Database insertion failed for trade ID %s",
                        db_trade["trade_id"]
                    )

        elif "status" in message:
            logger.info("Kraken response: %s", message)

        elif message.get("error"):
            logger.error("Kraken error: %s", message)

        elif channel == "heartbeat":
            logger.debug("Heartbeat received")

    async def stream(self):

        reconnect_delay = RECONNECT_DELAY

        while True:

            try:
                logger.info("Connecting to Kraken...")

                # Establish database connection before streaming.
                self.db.connect()
                logger.info("TimescaleDB connection successful")

                async with connect(
                    KRAKEN_WS_URL,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=10
                ) as websocket:

                    logger.info("Connected to Kraken successfully")

                    await websocket.send(json.dumps(SUBSCRIPTION))

                    logger.info(
                        "Trade subscription sent for: %s",
                        ", ".join(SYMBOLS)
                    )

                    async for raw_message in websocket:
                        await self.process_message(raw_message)

                        reconnect_delay = RECONNECT_DELAY

            except asyncio.CancelledError:
                raise

            except Exception:
                logger.exception("Collector interrupted")

            logger.warning(
                "Reconnecting in %s seconds...",
                reconnect_delay
            )

            await asyncio.sleep(reconnect_delay)

            reconnect_delay = min(
                reconnect_delay * 2,
                MAX_RECONNECT_DELAY
            )

    async def close(self):
        self.db.close()


async def main():

    collector = MarketStreamCollector()

    logger.info("Starting Kraken Market Data Collector with TimescaleDB")
    logger.info("Instruments: %s", ", ".join(SYMBOLS))

    try:
        await collector.stream()

    except KeyboardInterrupt:
        logger.info("Collector stopped by user")

    finally:
        await collector.close()


if __name__ == "__main__":
    asyncio.run(main())
