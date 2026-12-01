"""Process-local fixed and adaptive capacity targets for the private warm pool."""

import logging
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from control_plane.config.defaults import (
    DEFAULT_POOL_COOLDOWN_SECONDS,
    DEFAULT_POOL_MIN_SAMPLES,
    DEFAULT_POOL_WINDOW_SECONDS,
)
from control_plane.config.settings import validate_pool_policy
from control_plane.storage.base import LifecycleStoreError

_LOG = logging.getLogger(__name__)
_NANOSECONDS = 1_000_000_000


def _nanoseconds(seconds: float) -> int:
    """Round to monotonic clock precision without overflowing large finite durations."""
    whole, fraction = divmod(seconds, 1)
    return int(whole) * _NANOSECONDS + round(fraction * _NANOSECONDS)


@dataclass
class _Window:
    """Count compatible first claim attempts in one monotonic interval."""

    requests: int = 0
    misses: int = 0

    def has_pressure(self, minimum: int) -> bool:
        """Require both enough samples and at least one unmet initial request."""
        return self.requests >= minimum and self.misses > 0


class PoolPolicy:
    """Share the current target between request admission and the single pool worker."""

    def __init__(
        self, fixed_size: int, *, minimum: int | None = None, maximum: int | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        window_seconds: float = DEFAULT_POOL_WINDOW_SECONDS, min_samples: int = DEFAULT_POOL_MIN_SAMPLES,
        cooldown_seconds: float = DEFAULT_POOL_COOLDOWN_SECONDS,
    ) -> None:
        """Start at the configured minimum in adaptive mode and discard process-local history."""
        validate_pool_policy(fixed_size, minimum, maximum, window_seconds, min_samples, cooldown_seconds)
        self._adaptive = minimum is not None
        self._minimum = fixed_size if minimum is None else minimum
        self._maximum = fixed_size if maximum is None else maximum
        self._target = self._minimum
        self._clock = monotonic
        self._start_ns = _nanoseconds(monotonic())
        self._window_ns = max(1, _nanoseconds(window_seconds))
        self._min_samples = min_samples
        self._cooldown_ns = _nanoseconds(cooldown_seconds)
        self._next_change_ns = 0
        self._evaluated = 0
        self._windows: dict[int, _Window] = {}

    @property
    def target(self) -> int:
        """Return the current desired number of private members."""
        return self._target

    @property
    def enabled(self) -> bool:
        """Keep serving compatible demand even when an adaptive target starts at zero."""
        return self._maximum > 0

    @property
    def adaptive(self) -> bool:
        """Return whether the configured bounds enable observation and resizing."""
        return self._adaptive

    def _elapsed_ns(self) -> int:
        """Use the same integral clock for assigning samples and scheduling window closure."""
        return _nanoseconds(self._clock()) - self._start_ns

    def seconds_until_evaluation(self) -> float:
        """Return zero for any unexamined closed window, even after another request arrives."""
        if not self.adaptive or not self.enabled:
            return math.inf
        remaining_ns = max(0, (self._evaluated + 1) * self._window_ns - self._elapsed_ns())
        try:
            return remaining_ns / _NANOSECONDS
        except OverflowError:
            # A direct Python caller may supply integers beyond the floating timer's range.
            return math.inf

    def record(self, hit: bool) -> None:
        """Count one compatible request when its first claim returns, on the service event loop."""
        if not self.adaptive or not self.enabled:
            return
        index = self._elapsed_ns() // self._window_ns
        if index not in self._windows:
            # A delayed worker needs only the two latest completed windows and current arrivals.
            self._windows = {i: window for i, window in self._windows.items() if i >= index - 2}
            self._windows[index] = _Window()
        window = self._windows[index]
        window.requests += 1
        if not hit:
            window.misses += 1

    async def evaluate(self, headroom: Callable[[int], Awaitable[bool | None]]) -> None:
        """Examine completed windows once per worker tick and change the target by at most one."""
        if not self.adaptive or not self.enabled:
            return
        now_ns = self._elapsed_ns()
        index = now_ns // self._window_ns
        if index <= self._evaluated:
            return
        self._evaluated = index
        latest = self._windows.get(index - 1, _Window())
        _LOG.info("warm_pool_window requests=%d hits=%d misses=%d target=%d",
                  latest.requests, latest.requests - latest.misses, latest.misses, self.target)
        if index < 2 or now_ns < self._next_change_ns:
            return
        prior = self._windows.get(index - 2, _Window())
        old = self.target
        if latest.requests == prior.requests == 0 and old > self._minimum:
            self._target -= 1
            reason = "idle"
        elif old < self._maximum and latest.has_pressure(self._min_samples) and prior.has_pressure(self._min_samples):
            try:
                available = await headroom(old + 1)
            except LifecycleStoreError:
                available = None
            reason = "capacity_unknown" if available is None else "capacity"
            if available:
                self._target += 1
                reason = "sustained_misses"
        else:
            return
        if self.target != old:
            self._next_change_ns = self._elapsed_ns() + self._cooldown_ns
        _LOG.info("warm_pool_decision old_target=%d target=%d reason=%s", old, self.target, reason)
