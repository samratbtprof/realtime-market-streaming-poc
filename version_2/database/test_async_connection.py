
from version_2.database.async_db_writer import AsyncDatabaseWriter
from version_2.utils.asyncio_runner import run_async


async def main():
    writer = AsyncDatabaseWriter(
        db_config={"dbname": "market_benchmark"}
    )

    try:
        await writer.connect()
        print("Asynchronous database connection successful.")

    finally:
        await writer.close()
        print("Database connection closed.")


if __name__ == "__main__":
    run_async(main())
