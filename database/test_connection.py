
import os
from dotenv import load_dotenv
import psycopg

load_dotenv()

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "telemetry",
    "user": "postgres",
    "password": os.getenv("DB_PASSWORD"),
}

try:
    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT version();")
            result = cur.fetchone()

            print("Database connection successful!")
            print(result[0])

except Exception as error:
    print("Database connection failed:")
    print(error)
