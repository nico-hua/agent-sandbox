"""Single-event-loop foreground FIFO and shared Docker provisioning admission."""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from itertools import islice
from typing import Never

from control_plane.common.async_tasks import wait_for_completion
from control_plane.config.settings import validate_create_queue
from control_plane.domain.errors import (
    SandboxCreateCapacityExceeded,
    SandboxCreateClientDisconnected,
    SandboxCreateQueueFull,
    SandboxCreateQueueTimeout,
)
from control_plane.domain.sandbox import SandboxCreateResult

_LOG = logging.getLogger(__name__)
ReadyProbe = Callable[[bool], Awaitable[SandboxCreateResult | None]]


@dataclass(eq=False)
class _Request:
    """Keep arrival order across asynchronous claims without allocating any sandbox resources."""

    needs_sample: bool
    wake: asyncio.Event = field(default_factory=asyncio.Event)
    deadline: float | None = None
    seen_publication: int = -1

    async def wait(self, disconnect: Callable[[], Awaitable[None]] | None) -> None:
        """Observe closure only during a passive wait, settling the listener before returning."""
        self.wake.clear()
        async with asyncio.timeout_at(self.deadline):
            if disconnect is None:
                await self.wake.wait()
                return
            listener = asyncio.ensure_future(disconnect())
            listener.add_done_callback(lambda _: self.wake.set())
            try:
                await self.wake.wait()
            finally:
                listener.cancel()
                cancellation = await wait_for_completion(listener)
                if not listener.cancelled():
                    listener.result()
                    raise SandboxCreateClientDisconnected()
                if cancellation is not None:
                    raise cancellation


class CreateAdmission:
    """Give foreground requests FIFO cold slots and the oldest compatible waiter first claim."""

    def __init__(
        self, limit: int, size: int, timeout_seconds: float, wake_worker: Callable[[], None],
    ) -> None:
        """Configure local waiting capacity and the shared provisioning limit."""
        validate_create_queue(size, timeout_seconds)
        self._limit = limit
        self._size = size
        self._timeout_seconds = timeout_seconds
        self._wake_worker = wake_worker
        self._requests: dict[_Request, None] = {}
        self._compatible: dict[_Request, None] = {}
        self._publication = 0
        self._empty_publication = -1
        self._direct_claims = 0
        self._stopped = False
        self._epoch = 0
        self._background_blocked = False
        self.in_progress = 0
        self.depth = 0

    def start(self) -> None:
        """Open admission for the next application lifespan."""
        self._stopped = False

    def stop(self) -> None:
        """Immediately disown queued requests, including those asleep across a restart."""
        self._stopped = True
        self._epoch += 1
        self._publication += 1
        self._background_blocked = False
        for request in self._requests:
            request.wake.set()
        self._requests.clear()
        self._compatible.clear()
        self.depth = 0

    def ready_available(self) -> None:
        """Give the oldest compatible request another claim after a committed publication."""
        self._publication += 1
        if request := self._first_compatible():
            request.wake.set()

    def _first_compatible(self) -> _Request | None:
        """Return the oldest foreground contender eligible for the single ready profile."""
        return next(iter(self._compatible), None)

    def _notify(self) -> None:
        """Wake only the front contenders or a background fill that previously yielded to them."""
        if self._requests:
            for request in islice(self._requests, self._limit - self.in_progress):
                request.wake.set()
            if request := self._first_compatible():
                request.wake.set()
        elif self._background_blocked and self.in_progress + self._direct_claims < self._limit and not self._stopped:
            self._background_blocked = False
            self._wake_worker()

    def acquire_background(self) -> None:
        """Start a fill only while foreground has no outstanding request and a slot is free."""
        if self._stopped or self._requests or self.in_progress + self._direct_claims >= self._limit:
            self._background_blocked = not self._stopped
            raise SandboxCreateCapacityExceeded()
        self.in_progress += 1

    def release(self) -> None:
        """Release one transaction only after its owner has settled provisioning and compensation."""
        self.in_progress -= 1
        self._notify()

    def _reject(self, reason: str, error: SandboxCreateCapacityExceeded) -> Never:
        """Report fixed rejection categories without including identities or option values."""
        _LOG.info("create_rejected reason=%s queue_depth=%d in_progress=%d", reason, self.depth, self.in_progress)
        raise error

    async def acquire(
        self, probe: ReadyProbe | None, record: Callable[[bool], None],
        disconnect: Callable[[], Awaitable[None]] | None,
    ) -> SandboxCreateResult | None:
        """Return an existing lease or reserve one cold slot for the calling foreground task."""
        if self._stopped:
            self._reject("stopping", SandboxCreateCapacityExceeded())
        epoch = self._epoch
        if self._size == 0:
            # Keep independent ready handoffs with the original nonblocking cold path.
            if probe is not None:
                self._direct_claims += 1
                try:
                    if (result := await probe(True)) is not None:
                        return result
                finally:
                    self._direct_claims -= 1
                    self._notify()
            if epoch != self._epoch:
                self._reject("stopping", SandboxCreateCapacityExceeded())
            if self.in_progress >= self._limit:
                self._reject("concurrency", SandboxCreateCapacityExceeded())
            self.in_progress += 1
            return None

        request = _Request(needs_sample=probe is not None)
        self._requests[request] = None
        if probe is not None:
            self._compatible[request] = None
        try:
            return await self._acquire_in_order(request, probe, record, disconnect)
        finally:
            # Rejection or abandonment before a first claim is still unmet demand.
            if request.needs_sample:
                record(False)
            if request in self._requests:
                # Removing a rejected tail must not interrupt an older ASGI wait.
                frees_turn = (request is self._first_compatible()
                              or request in islice(self._requests, self._limit - self.in_progress))
                del self._requests[request]
                self._compatible.pop(request, None)
                if request.deadline is not None:
                    self.depth -= 1
                if frees_turn or not self._requests:
                    self._notify()

    async def _acquire_in_order(
        self, request: _Request, probe: ReadyProbe | None, record: Callable[[bool], None],
        disconnect: Callable[[], Awaitable[None]] | None,
    ) -> SandboxCreateResult | None:
        """Recheck FIFO turns after each handoff, slot release, or ready publication."""
        loop = asyncio.get_running_loop()
        while request in self._requests:
            if request.deadline is not None and loop.time() >= request.deadline:
                self._reject("queue_timeout", SandboxCreateQueueTimeout())
            if probe is not None and request is self._first_compatible():
                if request.seen_publication != self._publication:
                    # Mark the observed generation before awaiting. A publication during
                    # the claim is a new opportunity even if its acknowledgement was late.
                    request.seen_publication = self._publication
                    sample, request.needs_sample = request.needs_sample, False
                    result = await probe(sample)
                    if result is not None:
                        return result
                    if request.seen_publication == self._publication:
                        self._record_empty(record)
                    continue
            elif request.needs_sample and self._empty_publication == self._publication:
                record(False)
                request.needs_sample = False

            # A slow earlier claim retains its own cold fallback. Spare slots
            # beyond those earlier contenders can still serve incompatible work.
            has_slot = request in islice(self._requests, self._limit - self.in_progress)
            if has_slot and (probe is None or self._empty_publication == self._publication):
                self.in_progress += 1
                return None
            if not has_slot and request.deadline is None:
                if self.depth >= self._size:
                    self._reject("queue_full", SandboxCreateQueueFull())
                self.depth += 1
                _LOG.info("create_queued queue_depth=%d in_progress=%d", self.depth, self.in_progress)
                request.deadline = loop.time() + self._timeout_seconds
            try:
                # Never apply the passive wait timer to a submitted SQLite claim.
                await request.wait(disconnect)
            except asyncio.CancelledError:
                _LOG.info("create_withdrawn reason=cancelled queue_depth=%d", self.depth)
                raise
            except SandboxCreateClientDisconnected:
                _LOG.info("create_rejected reason=disconnected queue_depth=%d", self.depth)
                raise
            except TimeoutError:
                self._reject("queue_timeout", SandboxCreateQueueTimeout())
        self._reject("stopping", SandboxCreateCapacityExceeded())

    def _record_empty(self, record: Callable[[bool], None]) -> None:
        """Count waiting demand only once SQLite found this publication generation empty."""
        if self._empty_publication == self._publication:
            return
        self._empty_publication = self._publication
        for contender in self._compatible:
            if contender.needs_sample:
                record(False)
                contender.needs_sample = False
        self._notify()
