
import asyncio
import pytest

from version_2.database.retry_handler import RetryHandler


def test_operation_succeeds_first_attempt():
    """Verify that a successful operation is executed only once."""

    async def run_test():
        handler = RetryHandler(
            max_attempts=5,
            initial_delay=0.01,
            max_delay=0.05
        )

        attempts = 0

        async def sample_operation():
            nonlocal attempts
            attempts += 1
            return "SUCCESS"

        result = await handler.execute(sample_operation)

        assert result == "SUCCESS"
        assert attempts == 1

    asyncio.run(run_test())


def test_operation_succeeds_after_retries():
    """Verify recovery after two temporary failures."""

    async def run_test():
        handler = RetryHandler(
            max_attempts=5,
            initial_delay=0.01,
            max_delay=0.05
        )

        attempts = 0

        async def sample_operation():
            nonlocal attempts
            attempts += 1

            if attempts < 3:
                raise ConnectionError("Temporary database failure")

            return "SUCCESS"

        result = await handler.execute(sample_operation)

        assert result == "SUCCESS"
        assert attempts == 3

    asyncio.run(run_test())


def test_retry_exhaustion():
    """Verify that execution stops after the configured attempts."""

    async def run_test():
        handler = RetryHandler(
            max_attempts=5,
            initial_delay=0.01,
            max_delay=0.05
        )

        attempts = 0

        async def sample_operation():
            nonlocal attempts
            attempts += 1
            raise ConnectionError("Database unavailable")

        with pytest.raises(ConnectionError):
            await handler.execute(sample_operation)

        assert attempts == 5

    asyncio.run(run_test())


def test_non_retryable_exception_is_not_retried():
    """
    Verify that an unexpected programming error is propagated
    immediately instead of consuming all configured attempts.
    """

    async def run_test():
        handler = RetryHandler(
            max_attempts=5,
            initial_delay=0.01,
            max_delay=0.05,
            retry_exceptions=(ConnectionError,)
        )

        attempts = 0

        async def sample_operation():
            nonlocal attempts
            attempts += 1
            raise AttributeError("Unexpected programming error")

        with pytest.raises(AttributeError):
            await handler.execute(sample_operation)

        # The operation must execute only once.
        assert attempts == 1

    asyncio.run(run_test())
