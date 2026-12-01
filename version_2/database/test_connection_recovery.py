
import logging
from datetime import datetime, timezone
from time import time_ns

import psycopg

from version_2.database.async_db_writer import AsyncDatabaseWriter
from version_2.utils.asyncio_runner import run_async


# Display database recovery logs during this test.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)


async def main():

    # Use the separate benchmark database for this test.
    writer = AsyncDatabaseWriter(
        db_config={"dbname": "market_benchmark"}
    )

    admin_conn = None

    try:
        # Step 1: Establish the writer's database connection.
        await writer.connect()

        print("Writer database connection established.")

        # Step 2: Retrieve the PostgreSQL backend process ID
        # associated with the writer connection.
        async with writer.conn.cursor() as cur:
            await cur.execute("SELECT pg_backend_pid()")
            row = await cur.fetchone()

        backend_pid = row[0]

        print(f"Writer backend PID: {backend_pid}")

        # Step 3: Open a separate administrative connection.
        # This connection will terminate the writer's backend.
        admin_conn = await psycopg.AsyncConnection.connect(
            **writer.db_config
        )

        # Step 4: Terminate the writer's PostgreSQL backend.
        async with admin_conn.cursor() as cur:
            await cur.execute(
                "SELECT pg_terminate_backend(%s)",
                (backend_pid,)
            )
            terminated = await cur.fetchone()

        assert terminated[0] is True

        print("Writer database backend terminated successfully.")

        # Step 5: Prepare one uniquely identifiable test trade.
        trade_id = time_ns()

        trade = {
            "timestamp": datetime.now(timezone.utc),
            "symbol": "BENCHMARK/RECOVERY",
            "side": "buy",
            "price": 65000.0,
            "qty": 0.01,
            "trade_id": trade_id,
        }

        # Step 6: Attempt insertion using the terminated connection.
        # The writer should detect the connection failure,
        # reconnect and retry the insertion automatically.
        processed = await writer.insert_trades([trade])

        assert processed == 1

        print("Recovery test PASSED: Batch insertion succeeded.")
        print(f"Recovered trade ID: {trade_id}")

        # Step 7: Verify that the recovered trade exists exactly once.
        async with writer.conn.cursor() as cur:
            await cur.execute(
                """
                SELECT COUNT(*)
                FROM market_trades
                WHERE symbol = %s
                  AND trade_id = %s
                """,
                ("BENCHMARK/RECOVERY", trade_id)
            )

            row = await cur.fetchone()

        assert row[0] == 1

        print("Data integrity test PASSED: Exactly one record persisted.")

    finally:
        # Close the administrative connection.
        if admin_conn is not None and not admin_conn.closed:
            await admin_conn.close()

        # Close the writer connection.
        await writer.close()

        print("Database connections closed.")


if __name__ == "__main__":
    run_async(main())
