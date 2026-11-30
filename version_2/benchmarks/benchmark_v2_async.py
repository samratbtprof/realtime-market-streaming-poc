
import argparse
import math
import os
from datetime import datetime, timedelta, timezone
from statistics import fmean
from time import perf_counter, time_ns

from dotenv import load_dotenv

from version_2.utils.asyncio_runner import run_async


def generate_trades(record_count):
    """Generate a synthetic workload for the V2 benchmark."""

    base_time = datetime.now(timezone.utc)
    run_id = time_ns()

    trades = []

    for i in range(record_count):
        trades.append({
            "timestamp": base_time + timedelta(microseconds=i),
            "symbol": "BENCHMARK/V2",
            "side": "buy" if i % 2 == 0 else "sell",
            "price": 60000.0 + (i * 0.01),
            "qty": 0.001 + ((i % 100) * 0.00001),
            "trade_id": run_id + i,
        })

    return trades


async def run_benchmark(record_count, batch_size):

    # Load the existing database configuration.
    load_dotenv()

    # Use the separate benchmark database, not the live telemetry DB.
    os.environ["DB_NAME"] = "market_benchmark"

    # Import after overriding DB_NAME because DB_CONFIG is
    # initialized when the writer module is imported.
    from version_2.database.async_db_writer import AsyncDatabaseWriter

    trades = generate_trades(record_count)

    # Divide the workload into batches.
    batches = [
        trades[i:i + batch_size]
        for i in range(0, record_count, batch_size)
    ]

    batch_latencies_ms = []
    records_processed = 0

    writer = AsyncDatabaseWriter()

    try:
        # Establish the database connection before timing starts.
        await writer.connect()

        print("Version 2 asynchronous database benchmark")
        print("Database: market_benchmark")
        print(f"Records requested: {record_count}")
        print(f"Batch size: {batch_size}")
        print(f"Number of batches: {len(batches)}")
        print("Starting batch inserts...")

        total_start = perf_counter()

        for batch in batches:

            # Measure the execution time of each database batch.
            batch_start = perf_counter()

            processed = await writer.insert_trades(batch)

            batch_end = perf_counter()

            batch_latencies_ms.append(
                (batch_end - batch_start) * 1000
            )

            records_processed += processed

        total_elapsed = perf_counter() - total_start

    finally:
        # Always close the database connection.
        await writer.close()

    # Calculate benchmark metrics.
    sorted_latencies = sorted(batch_latencies_ms)

    average_batch_latency = fmean(batch_latencies_ms)

    p95_index = math.ceil(
        0.95 * len(sorted_latencies)
    ) - 1

    p95_batch_latency = sorted_latencies[p95_index]

    throughput = records_processed / total_elapsed

    average_record_time = (
        total_elapsed * 1000 / records_processed
    )

    print("\nBenchmark results")
    print("-----------------")
    print(f"Records processed:          {records_processed}")
    print(f"Total execution time:       {total_elapsed:.4f} seconds")
    print(f"Throughput:                 {throughput:.2f} records/second")
    print(f"Average batch latency:      {average_batch_latency:.4f} ms")
    print(f"P95 batch latency:          {p95_batch_latency:.4f} ms")
    print(f"Amortized time per record:  {average_record_time:.4f} ms")


def main():

    parser = argparse.ArgumentParser(
        description="Version 2 asynchronous database benchmark"
    )

    parser.add_argument(
        "--records",
        type=int,
        default=1000,
        help="Number of synthetic records (default: 1000)",
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=100,
        help="Number of records per database batch (default: 100)",
    )

    args = parser.parse_args()

    if args.records <= 0:
        parser.error("--records must be greater than zero")

    if args.batch_size <= 0:
        parser.error("--batch-size must be greater than zero")

    run_async(
        run_benchmark(
            args.records,
            args.batch_size
        )
    )


if __name__ == "__main__":
    main()
