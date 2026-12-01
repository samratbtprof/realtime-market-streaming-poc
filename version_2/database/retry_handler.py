
"""
Retry Handler

The retry handler should be generic. It should accept an asynchronous
operation rather than directly depending on AsyncDatabaseWriter.
This makes it reusable and independently testable.
"""

import asyncio
import logging

from collections.abc import Awaitable, Callable
from typing import TypeVar


logger = logging.getLogger("retry_handler")

# Preserve the return type of the asynchronous operation.
T = TypeVar("T")


class RetryHandler:
    """
    Execute an asynchronous operation with bounded exponential backoff.

    The handler is independent of the operation being executed.
    It can therefore be reused for database writes or other
    asynchronous operations.
    """

    def __init__(
        self,
        max_attempts=5,
        initial_delay=1.0,
        max_delay=10.0,
        retry_exceptions=(Exception,)
    ):
        # Exception types that are considered retryable.
        self.retry_exceptions = retry_exceptions

        # Maximum number of attempts, including the first attempt.
        self.max_attempts = max_attempts

        # Delay before the first retry.
        self.initial_delay = initial_delay

        # Upper limit for exponential backoff.
        self.max_delay = max_delay

        # Validate configuration to prevent invalid retry behaviour.
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")

        if self.initial_delay < 0:
            raise ValueError("initial_delay cannot be negative")

        if self.max_delay < 0:
            raise ValueError("max_delay cannot be negative")

    async def execute(
        self,
        operation: Callable[[], Awaitable[T]]
    ) -> T:

        """
        Execute an asynchronous operation and retry on failure.

        Args:
            operation: An asynchronous callable requiring no arguments.

        Returns:
            The result returned by the successful operation.

        Raises:
            Exception: The final exception if all attempts fail.
        """

        delay = self.initial_delay

        for attempt in range(1, self.max_attempts + 1):

            try:
                # Execute the supplied asynchronous operation.
                return await operation()

            except self.retry_exceptions:

                # Stop retrying after the configured attempt limit.
                if attempt == self.max_attempts:
                    logger.exception(
                        "Operation failed after %s attempts",
                        self.max_attempts
                    )
                    raise

                logger.exception(
                    "Operation failed | Attempt: %s/%s",
                    attempt,
                    self.max_attempts
                )

                logger.warning(
                    "Retrying operation in %.1f seconds...",
                    delay
                )

                # Wait before the next attempt.
                await asyncio.sleep(delay)

                # Increase the delay exponentially, up to the limit.
                delay = min(
                    delay * 2,
                    self.max_delay
                )
