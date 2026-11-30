
import argparse
import math
import os
from datetime import datetime, timedelta, timezone
from statistics import fmean
from time import perf_counter, time_ns

from dotenv import load_dotenv

def generate_trades(record_count):
    """Generate a repeatable synthetic workload."""
    base_time = datetime.now(timezone.utc)
    run_id = time_ns()

    trades = []

    for i in range(record_count):
        trades.append({
            "timestamp": base_time + timedelta(microseconds=i),
            "symbol": "BENCHMARK/V1",
            "side": "buy" if i % 2 == 0 else "sell",
            "price": 60000.0 + (i * 0.01),
            "qty": 0.001 + ((i % 100) * 0.00001),
            "trade_id": run_id + i,
        })

    return trades


def main():
    parser = argparse.ArgumentParser(
        description="Version 1 synchronous database benchmark"
    )
    parser.add_argument(
        "--records",
        type=int,
        default=100,
        help="Number of synthetic records to insert (default: 100)",
    )
    args = parser.parse_args()

    if args.records <= 0:
        parser.error("--records must be greater than zero")

    # Load existing database settings, then override only the database name.
    load_dotenv()
    os.environ["DB_NAME"] = "market_benchmark"

    # Import after overriding DB_NAME because the writer reads DB_CONFIG
    # when its module is imported.
    from database.db_writer_reusable import DatabaseWriter

    trades = generate_trades(args.records)
    latencies_ms = []

    writer = DatabaseWriter()

    try:
        # Establish the connection before measuring insert performance.
        writer.connect()

        print("Version 1 synchronous database benchmark")
        print("Database: market_benchmark")
        print(f"Records requested: {args.records}")
        print("Starting inserts...")

        total_start = perf_counter()

        for trade in trades:
            insert_start = perf_counter()

            writer.insert_trade(trade)

            insert_end = perf_counter()
            latencies_ms.append(
                (insert_end - insert_start) * 1000
            )

        total_elapsed = perf_counter() - total_start

    finally:
        writer.close()

    sorted_latencies = sorted(latencies_ms)

    average_latency = fmean(latencies_ms)
    p95_index = math.ceil(0.95 * len(sorted_latencies)) - 1
    p95_latency = sorted_latencies[p95_index]
    throughput = args.records / total_elapsed

    print("\nBenchmark results")
    print("-----------------")
    print(f"Records inserted:       {args.records}")
    print(f"Total execution time:   {total_elapsed:.4f} seconds")
    print(f"Throughput:             {throughput:.2f} records/second")
    print(f"Average insert latency: {average_latency:.4f} ms")
    print(f"P95 insert latency:     {p95_latency:.4f} ms")


if __name__ == "__main__":
    main()
