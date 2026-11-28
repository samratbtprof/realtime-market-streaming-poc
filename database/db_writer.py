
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


def get_connection():
    """Create and return a PostgreSQL connection."""

    return psycopg.connect(**DB_CONFIG)


def insert_trade(trade):
    """Insert one market trade into TimescaleDB."""

    query = """
        INSERT INTO market_trades (
            time,
            symbol,
            side,
            price,
            qty,
            trade_id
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

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(query, trade)

        return conn.info
