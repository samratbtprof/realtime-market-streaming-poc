
import asyncio

import pytest

from version_2.database.workers.batch_worker import (
    BatchWorker,
    WorkerState,
)


def test_initial_worker_state():
    """A newly created worker should be in CREATED state."""

    worker = BatchWorker()

    assert worker.state == WorkerState.CREATED
    assert worker.is_running is False
    assert worker.task is None
    assert worker.error is None


def test_worker_completes_successfully():
    """A worker should transition to STOPPED after normal completion."""

    async def scenario():
        async def sample_work():
            await asyncio.sleep(0.01)

        worker = BatchWorker()

        worker.start(lambda: sample_work())

        assert worker.state == WorkerState.RUNNING
        assert worker.is_running is True

        await worker.wait()

        assert worker.state == WorkerState.STOPPED
        assert worker.is_running is False
        assert worker.error is None

    asyncio.run(scenario())


def test_worker_failure_is_captured_and_propagated():
    """Worker exceptions should be captured and propagated to the caller."""

    async def scenario():
        async def failing_work():
            raise RuntimeError("Simulated worker failure")

        worker = BatchWorker()

        worker.start(lambda: failing_work())

        with pytest.raises(RuntimeError, match="Simulated worker failure"):
            await worker.wait()

        assert worker.state == WorkerState.FAILED
        assert isinstance(worker.error, RuntimeError)
        assert worker.is_running is False

    asyncio.run(scenario())


def test_graceful_stop_request():
    """A stop request should change state without cancelling the task."""

    async def scenario():
        started = asyncio.Event()
        finish = asyncio.Event()

        async def sample_work():
            started.set()
            await finish.wait()

        worker = BatchWorker()
        worker.start(lambda: sample_work())

        await started.wait()

        worker.request_stop()

        assert worker.state == WorkerState.STOPPING
        assert worker.is_running is True

        finish.set()
        await worker.wait()

        assert worker.state == WorkerState.STOPPED

    asyncio.run(scenario())


def test_intentional_cancellation():
    """Explicit cancellation should result in STOPPED state."""

    async def scenario():
        started = asyncio.Event()

        async def sample_work():
            started.set()
            await asyncio.Event().wait()

        worker = BatchWorker()
        worker.start(lambda: sample_work())

        await started.wait()
        await worker.cancel()

        assert worker.state == WorkerState.STOPPED
        assert worker.is_running is False
        assert worker.error is None

    asyncio.run(scenario())


def test_unexpected_cancellation():
    """External task cancellation should result in FAILED state."""

    async def scenario():
        started = asyncio.Event()

        async def sample_work():
            started.set()
            await asyncio.Event().wait()

        worker = BatchWorker()
        worker.start(lambda: sample_work())

        await started.wait()

        # Simulate cancellation from outside BatchWorker.cancel().
        worker.task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await worker.wait()

        assert worker.state == WorkerState.FAILED
        assert isinstance(worker.error, asyncio.CancelledError)
        assert worker.is_running is False

    asyncio.run(scenario())


def test_worker_cannot_be_started_twice():
    """A worker instance must not be started more than once."""

    async def scenario():
        async def sample_work():
            await asyncio.sleep(0.01)

        worker = BatchWorker()
        worker.start(lambda: sample_work())

        with pytest.raises(RuntimeError, match="cannot start"):
            worker.start(lambda: sample_work())

        await worker.wait()

    asyncio.run(scenario())


def test_wait_before_start_raises_error():
    """Waiting on a worker that has not started should raise an error."""

    async def scenario():
        worker = BatchWorker()

        with pytest.raises(RuntimeError, match="has not been started"):
            await worker.wait()

    asyncio.run(scenario())
