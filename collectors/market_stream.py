
import asyncio
import json
import logging

from websockets.asyncio.client import connect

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

logger = logging.getLogger("market_stream")


def process_message(raw_message):
    """Parse and process incoming Kraken messages."""

    try:
        message = json.loads(raw_message)
    except json.JSONDecodeError:
        logger.warning("Received invalid JSON message")
        return 0

    channel = message.get("channel")

    # Trade events
    if channel == "trade":

        trades = message.get("data", [])
        event_type = message.get("type", "unknown")

        for trade in trades:

            symbol = trade.get("symbol")
            side = trade.get("side")
            price = trade.get("price")
            quantity = trade.get("qty")
            timestamp = trade.get("timestamp")
            trade_id = trade.get("trade_id")

            logger.info(
                "%s | %s | %s | Price: %s | Qty: %s | "
                "Timestamp: %s | Trade ID: %s",
                event_type,
                symbol,
                side,
                price,
                quantity,
                timestamp,
                trade_id
            )

        return len(trades)

    # Subscription acknowledgement and other responses
    if "status" in message:
        logger.info("Kraken response: %s", message)
        return 0

    if message.get("method") == "subscribe":
        logger.info("Subscription response: %s", message)
        return 0

    if channel == "heartbeat":
        logger.debug("Heartbeat received")
        return 0

    if message.get("error"):
        logger.error("Kraken error: %s", message)
        return 0

    logger.debug("Other message: %s", message)
    return 0


async def stream_market_data():

    reconnect_delay = RECONNECT_DELAY

    while True:

        try:
            logger.info("Connecting to Kraken...")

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

                    trades_received = process_message(raw_message)

                    if trades_received > 0:
                        reconnect_delay = RECONNECT_DELAY

        except asyncio.CancelledError:
            raise

        except Exception as error:

            logger.error("WebSocket connection interrupted: %s", error)

        logger.warning(
            "Reconnecting in %s seconds...",
            reconnect_delay
        )

        await asyncio.sleep(reconnect_delay)

        reconnect_delay = min(
            reconnect_delay * 2,
            MAX_RECONNECT_DELAY
        )


async def main():

    logger.info("Starting Kraken Market Data Collector")
    logger.info("Instruments: %s", ", ".join(SYMBOLS))

    try:
        await stream_market_data()

    except KeyboardInterrupt:
        logger.info("Collector stopped by user")


if __name__ == "__main__":
    asyncio.run(main())
