"""Drive adaptive observation windows without sleeping through production intervals."""

import asyncio
import logging


class ManualPoolClock:
    """Advance the policy clock independently of real Docker operations and lease time."""

    def __init__(self, caplog, *, window_seconds=30):
        """Observe window closure from the real worker before driving the next interval."""
        self.now = 0.0
        self.window_seconds = window_seconds
        self.logs = caplog
        caplog.set_level(logging.INFO, logger="control_plane.services")

    def __call__(self):
        """Supply the monotonic timestamp used by the application's pool policy."""
        return self.now

    async def close_window(self, service):
        """Move one full interval and wait for its summary before submitting more traffic."""
        first = len(self.logs.records)
        self.now += self.window_seconds
        service._warm_pool.wake()
        async with asyncio.timeout(10):
            while True:
                for record in self.logs.records[first:]:
                    message = record.getMessage()
                    if message.startswith("warm_pool_window "):
                        return message
                await asyncio.sleep(0.01)
