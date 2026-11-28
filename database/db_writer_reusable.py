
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


class DatabaseWriter:

    def __init__(self):
        self.conn = None

    def connect(self):
        """Establish a reusable database connection."""
        if self.conn is None or self.conn.closed:
            self.conn = psycopg.connect(**DB_CONFIG)

    def insert_trade(self, trade):
        """Insert one trade into TimescaleDB."""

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

        self.connect()

        try:
            with self.conn.cursor() as cur:
                cur.execute(query, trade)

            self.conn.commit()

        except Exception:
            self.conn.rollback()
            raise

    def close(self):
        """Close the database connection."""
        if self.conn is not None and not self.conn.closed:
            self.conn.close()
            self.conn = None
