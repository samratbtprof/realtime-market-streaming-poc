
from version_2.database.async_db_writer import AsyncDatabaseWriter
from version_2.utils.asyncio_runner import run_async


async def main():
    writer = AsyncDatabaseWriter(
        db_config={"dbname": "market_benchmark"}
    )

    try:
        # Test 1: Establish the initial database connection.
        await writer.connect()
        first_connection = writer.conn

        print("Test 1 PASSED: Initial database connection established.")

        # Test 2: Calling connect() again should reuse the connection.
        await writer.connect()

        assert writer.conn is first_connection

        print("Test 2 PASSED: Existing connection reused.")

        # Test 3: Simulate a closed connection.
        # Keep the writer's reference so connect() must detect
        # that the existing connection is no longer usable.
        await first_connection.close()

        assert first_connection.closed

        # Request a connection again.
        await writer.connect()

        # A new connection object should now be available.
        assert writer.conn is not first_connection
        assert not writer.conn.closed

        print("Test 3 PASSED: New connection established after closure.")

    finally:
        # Always clean up the active database connection.
        await writer.close()
        print("Database connection closed.")


if __name__ == "__main__":
    run_async(main())
