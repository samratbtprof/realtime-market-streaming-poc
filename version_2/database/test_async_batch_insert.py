
from datetime import datetime, timedelta, timezone
from time import time_ns

from version_2.database.async_db_writer import AsyncDatabaseWriter
from version_2.utils.asyncio_runner import run_async


async def main():
    writer = AsyncDatabaseWriter(
        db_config={"dbname": "market_benchmark"}
    )

    record_count = 100
    run_id = time_ns()
    base_time = datetime.now(timezone.utc)

    trades = []

    for i in range(record_count):
        trades.append({
            "timestamp": base_time + timedelta(microseconds=i),
            "symbol": "BENCHMARK/V2",
            "side": "buy" if i % 2 == 0 else "sell",
            "price": 50000.0 + i,
            "qty": 0.01 + (i * 0.001),
            "trade_id": run_id + i,
        })
    print("First trade:", trades[0])
    print("Last trade:", trades[-1])
    try:
        #inserted = await writer.insert_trades(trades)
        first_result = await writer.insert_trades(trades)
        second_result = await writer.insert_trades(trades)
        
        print("Same batch keys:", trades[0]["timestamp"] == trades[0]["timestamp"]) #

        print(f"First batch processed: {first_result}")
        print(f"Second batch processed: {second_result}")

        print("Version 2 asynchronous batch insertion")
        print("---------------------------------------")
        print(f"Records submitted: {record_count}")
        #print(f"Records processed: {inserted}")

    finally:
        await writer.close()


if __name__ == "__main__":
    run_async(main())
