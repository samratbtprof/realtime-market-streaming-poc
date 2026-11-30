
import os

import psycopg
from dotenv import load_dotenv


load_dotenv()

DB_CONFIG = {
    "host": os.getenv("DB_HOST"),
    "port": os.getenv("DB_PORT"),
    "dbname": os.getenv("DB_NAME"),
    "user": os.getenv("DB_USER"),
    "password": os.getenv("DB_PASSWORD"),
}


class AsyncDatabaseWriter:
    """Reusable asynchronous database writer with batch insertion."""

    def __init__(self, db_config=None):
        self.conn = None

        # Allow a separate database configuration for benchmarks and tests.
        self.db_config = {**DB_CONFIG, **(db_config or {})}

    async def connect(self):
        """Establish a reusable asynchronous database connection."""

        if self.conn is None or self.conn.closed:
            self.conn = await psycopg.AsyncConnection.connect(
                **self.db_config
            )

    async def insert_trades(self, trades):
        """
        Insert multiple trades in a single transaction.

        Returns the number of records attempted, not necessarily
        the number inserted, because duplicate records are ignored.
        """

        if not trades:
            return 0

        query = """
            INSERT INTO market_trades (
                time, symbol, side, price, qty, trade_id
            )
            VALUES (
                %(timestamp)s,
                %(symbol)s,
                %(side)s,
                %(price)s,
                %(qty)s,
                %(trade_id)s
            )
            ON CONFLICT (time, symbol, trade_id) DO NOTHING;
        """

        await self.connect()

        async with self.conn.transaction():
            async with self.conn.cursor() as cur:
                await cur.executemany(query, trades)

        return len(trades)

    async def close(self):
        """Close the asynchronous database connection."""

        if self.conn is not None and not self.conn.closed:
            await self.conn.close()

        self.conn = None
