
"""
Tests for MarketStreamCollector worker monitoring.

These tests use mocked database and WebSocket components.
No live Kraken connection or TimescaleDB instance is required.
"""

import asyncio

import pytest

from version_2.collectors import market_stream_db_async as collector_module
from version_2.collectors.market_stream_db_async import MarketStreamCollector


def test_worker_failure_exception_is_propagated():
    """Verify that the original worker exception reaches the collector."""

    async def scenario():
        collector = MarketStreamCollector()

        async def failing_worker():
            raise ValueError("Simulated batch worker failure")

        worker_task = asyncio.create_task(failing_worker())

        # Allow the worker task to complete before checking it.
        await asyncio.sleep(0)

        with pytest.raises(
            ValueError,
            match="Simulated batch worker failure"
        ):
            await collector.raise_if_worker_stopped(worker_task)

    asyncio.run(scenario())


def test_unexpected_normal_worker_termination():
    """
    Verify that normal worker completion is treated as unexpected
    when the collector has not requested shutdown.
    """

    async def scenario():
        collector = MarketStreamCollector()

        async def completed_worker():
            return

        worker_task = asyncio.create_task(completed_worker())

        # Allow the worker task to complete.
        await worker_task

        with pytest.raises(
            RuntimeError,
            match="Batch worker stopped unexpectedly"
        ):
            await collector.raise_if_worker_stopped(worker_task)

    asyncio.run(scenario())


def test_worker_failure_detected_while_websocket_is_idle(monkeypatch):
    """
    Verify that worker failure is detected even when the WebSocket
    is waiting indefinitely for its next message.
    """

    class FakeBatchWriter:
        """Simulate a batch writer that fails after starting."""

        def start(self):
            pass

        async def wait(self):
            # Simulate the worker running briefly before failing.
            await asyncio.sleep(0.05)

            raise RuntimeError("Simulated database write failure")

    class FakeDatabase:
        """Provide a mock database connection method."""

        async def connect(self):
            pass

    class FakeWebSocket:
        """Simulate a WebSocket that never receives a message."""

        async def send(self, message):
            pass

        async def recv(self):
            # Remain idle until the monitoring code cancels this task.
            await asyncio.Event().wait()

    class FakeConnection:
        """Provide an asynchronous WebSocket context manager."""

        async def __aenter__(self):
            return FakeWebSocket()

        async def __aexit__(self, exc_type, exc_value, traceback):
            return False

    async def scenario():
        collector = MarketStreamCollector()

        # Replace real components with controlled test doubles.
        collector.batch_writer = FakeBatchWriter()
        collector.db = FakeDatabase()

        # Prevent any real WebSocket connection.
        def fake_connect(*args, **kwargs):
            return FakeConnection()

        monkeypatch.setattr(
            collector_module,
            "connect",
            fake_connect
        )

        # The worker must fail while websocket.recv() is still waiting.
        with pytest.raises(
            RuntimeError,
            match="Simulated database write failure"
        ):
            await collector.stream()

    asyncio.run(scenario())



def test_collector_graceful_shutdown_order():
    """
    Verify that the collector stops the batch writer, waits for it,
    and closes the database in the correct order.
    """

    async def scenario():
        collector = MarketStreamCollector()
        shutdown_events = []

        class FakeBatchWriter:
            async def stop(self):
                shutdown_events.append("worker_stop_requested")

            async def wait(self):
                shutdown_events.append("worker_finished")

        class FakeDatabase:
            async def close(self):
                shutdown_events.append("database_closed")

        collector.batch_writer = FakeBatchWriter()
        collector.db = FakeDatabase()

        await collector.close()

        assert shutdown_events == [
            "worker_stop_requested",
            "worker_finished",
            "database_closed"
        ]

    asyncio.run(scenario())


def test_database_closes_when_worker_shutdown_fails():
    """
    Verify that database cleanup still happens when the batch
    worker raises an exception during shutdown.
    """

    async def scenario():
        collector = MarketStreamCollector()
        shutdown_events = []

        class FakeBatchWriter:
            async def stop(self):
                shutdown_events.append("worker_stop_requested")

            async def wait(self):
                shutdown_events.append("worker_failed")
                raise RuntimeError("Simulated worker shutdown failure")

        class FakeDatabase:
            async def close(self):
                shutdown_events.append("database_closed")

        collector.batch_writer = FakeBatchWriter()
        collector.db = FakeDatabase()

        with pytest.raises(
            RuntimeError,
            match="Simulated worker shutdown failure"
        ):
            await collector.close()

        assert shutdown_events == [
            "worker_stop_requested",
            "worker_failed",
            "database_closed"
        ]

    asyncio.run(scenario())
