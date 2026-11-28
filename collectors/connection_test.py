
import asyncio
import json
from websockets.asyncio.client import connect

KRAKEN_WS_URL = "wss://ws.kraken.com/v2"

SUBSCRIPTION = {
    "method": "subscribe",
    "params": {
        "channel": "trade",
        "symbol": ["BTC/USD", "ETH/USD"],
        "snapshot": True
    }
}


async def main():
    print("Connecting to Kraken WebSocket...")

    async with connect(KRAKEN_WS_URL) as websocket:
        print("Connected successfully!")

        await websocket.send(json.dumps(SUBSCRIPTION))
        print("Trade subscription request sent.")

        print("\nWaiting for market data...\n")

        for count in range(10):
            message = await asyncio.wait_for(
                websocket.recv(),
                timeout=30
            )

            data = json.loads(message)

            print(f"\n--- Message {count + 1} ---")
            print(json.dumps(data, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
