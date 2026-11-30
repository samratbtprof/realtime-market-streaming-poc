import asyncio
import selectors
import sys


def run_async(coroutine):
    """Run an async application using a compatible event loop."""

    if sys.platform == "win32":
        asyncio.run(
            coroutine,
            loop_factory=lambda: asyncio.SelectorEventLoop(
                selectors.SelectSelector()
            )
        )
    else:
        asyncio.run(coroutine)