
import os
import logging

import psycopg
from dotenv import load_dotenv


# Logger for database connection and insertion operations.
logger = logging.getLogger("async_db_writer")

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
        """
        Establish a reusable asynchronous database connection.

        If the existing connection is missing or closed, establish
        a fresh connection.
        Logs connection attempts and failures.
        Propagates database errors rather than hiding them.
        """

        # Reuse an existing healthy connection.
        if self.conn is not None and not self.conn.closed:
            return

        # Discard any previous unusable connection.
        if self.conn is not None:
            self.conn = None

        try:
            logger.info("Connecting to the database...")

            self.conn = await psycopg.AsyncConnection.connect(
                **self.db_config
            )

            logger.info("Database connection established")

        except psycopg.Error:
            logger.exception("Database connection failed")
            self.conn = None
            raise


    async def insert_trades(self, trades):
        """
        Insert multiple trades in a single transaction.

        If a connection-related failure occurs, discard the
        existing connection, reconnect and retry the batch once.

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

        # Allow the original attempt plus one recovery attempt.
        max_attempts = 2

        for attempt in range(1, max_attempts + 1):

            try:
                # Ensure that a usable connection is available.
                await self.connect()

                # Execute the complete batch in one transaction.
                async with self.conn.transaction():
                    async with self.conn.cursor() as cur:
                        await cur.executemany(query, trades)

                logger.info(
                    "Batch insertion successful | Records: %s",
                    len(trades)
                )

                return len(trades)

            except (
                psycopg.OperationalError,
                psycopg.InterfaceError
            ):

                logger.exception(
                    "Database connection failure | Attempt: %s/%s",
                    attempt,
                    max_attempts
                )

                # Discard the potentially unusable connection.
                # The next connect() call will establish a new one.
                self.conn = None

                # If the retry has already been exhausted,
                # propagate the database exception.
                if attempt == max_attempts:
                    logger.error(
                        "Database batch insertion failed after recovery attempt"
                    )
                    raise

                logger.warning(
                    "Reconnecting to database before retrying batch..."
                )

        return 0


    async def close(self):
        """Close the asynchronous database connection."""

        if self.conn is not None and not self.conn.closed:
            await self.conn.close()

        self.conn = None
