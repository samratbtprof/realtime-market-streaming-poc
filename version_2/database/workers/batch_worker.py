import asyncio
import logging
from enum import Enum, auto
from typing import Awaitable, Callable, Optional


logger = logging.getLogger(__name__)


class WorkerState(Enum):
    """Possible lifecycle states of a background worker."""

    CREATED = auto()
    RUNNING = auto()
    STOPPING = auto()
    STOPPED = auto()
    FAILED = auto()


class BatchWorker:
    """
    Supervises the lifecycle of an asynchronous background task.

    The task itself is supplied by the component that owns the
    actual work (BatchWriter in our implementation).
    """

    def __init__(self, name: str = "BatchWorker"):
        self.name = name
        self.state = WorkerState.CREATED

        # The asyncio task is owned and monitored by this class.
        self._task: Optional[asyncio.Task[None]] = None

        # Retain the original exception for the calling component.
        self.error: Optional[BaseException] = None

        # Distinguish intentional cancellation from unexpected cancellation.
        self._cancellation_requested = False

    async def _run(self, worker_coroutine: Awaitable[None]) -> None:
        """Execute the supplied coroutine and track its outcome."""

        try:
            await worker_coroutine

        except asyncio.CancelledError as exc:
            if self._cancellation_requested:
                self.state = WorkerState.STOPPED
                logger.info("%s was intentionally cancelled", self.name)
            else:
                self.error = exc
                self.state = WorkerState.FAILED
                logger.error("%s was unexpectedly cancelled", self.name)

            raise

        except Exception as exc:
            self.error = exc
            self.state = WorkerState.FAILED

            logger.exception("%s failed: %s", self.name, exc)
            raise

        else:
            self.state = WorkerState.STOPPED
            logger.info("%s stopped successfully", self.name)

    def start(
        self,
        worker_coroutine_factory: Callable[[], Awaitable[None]],
    ) -> None:
        """
        Start the background worker.

        A coroutine factory ensures that the coroutine is created
        only when the worker is actually started.
        """

        if self.state != WorkerState.CREATED:
            raise RuntimeError(
                f"{self.name} cannot start from state {self.state.name}"
            )

        self.state = WorkerState.RUNNING

        worker_coroutine = None
        supervised_coroutine = None

        try:
            # Create the actual work coroutine.
            worker_coroutine = worker_coroutine_factory()

            # Wrap the work coroutine with lifecycle supervision.
            supervised_coroutine = self._run(worker_coroutine)

            # Schedule the supervised coroutine.
            self._task = asyncio.create_task(
                supervised_coroutine,
                name=self.name,
            )

        except Exception as exc:
            self.error = exc
            self.state = WorkerState.FAILED

            # Close any coroutines that were created but not scheduled.
            if supervised_coroutine is not None:
                supervised_coroutine.close()

            elif worker_coroutine is not None:
                worker_coroutine.close()

            logger.exception("Could not start %s", self.name)
            raise

        logger.info("%s started", self.name)

    def request_stop(self) -> None:
        """
        Record that graceful shutdown has been requested.

        This does not cancel the task. The owning component must
        signal its work loop to finish gracefully.
        """

        if self.state == WorkerState.RUNNING:
            self.state = WorkerState.STOPPING
            logger.info("%s shutdown requested", self.name)

    async def wait(self) -> None:
        """Wait for the worker to finish and propagate any failure."""

        if self._task is None:
            raise RuntimeError(f"{self.name} has not been started")

        await self._task

    async def cancel(self) -> None:
        """
        Request task cancellation.

        This is an emergency mechanism, not the normal graceful
        shutdown path.
        """

        if self._task is None or self._task.done():
            return

        self._cancellation_requested = True
        self.state = WorkerState.STOPPING

        self._task.cancel()

        try:
            await self._task
        except asyncio.CancelledError:
            # Cancellation is expected because this method requested it.
            pass

    @property
    def task(self) -> Optional[asyncio.Task[None]]:
        """Expose the task for lifecycle monitoring by the owner."""

        return self._task

    @property
    def is_running(self) -> bool:
        """Return whether the underlying task is still active."""

        return self._task is not None and not self._task.done()
