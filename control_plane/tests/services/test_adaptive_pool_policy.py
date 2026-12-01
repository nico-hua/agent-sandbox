"""Drive adaptive pool windows, target limits and cooldown with a monotonic test clock."""

import logging
import math
import sys

import pytest

from control_plane.services.pool_policy import PoolPolicy
from control_plane.storage.base import LifecycleStoreError


class Clock:
    """Provide an independently advanceable monotonic timestamp."""

    def __init__(self):
        """Start at a nonzero instant to detect accidental alignment to wall-clock time."""
        self.now = 101.0

    def __call__(self):
        """Return the current monotonic time."""
        return self.now


def pressure(policy):
    """Supply the minimum qualifying demand, including a single first-claim miss."""
    policy.record(hit=False)
    policy.record(hit=True)
    policy.record(hit=True)


async def available(target):
    """Admit the proposed size in unit tests independent of SQLite."""
    return True


@pytest.mark.anyio
async def test_two_complete_windows_grow_one_and_preserve_boundary_requests(caplog):
    """Record arrivals before a delayed evaluation without losing samples from either side."""
    clock = Clock()
    policy = PoolPolicy(0, minimum=0, maximum=1, monotonic=clock)
    caplog.set_level(logging.INFO)
    assert policy.enabled and policy.adaptive and policy.target == 0
    pressure(policy)
    clock.now += 29
    assert policy.seconds_until_evaluation() == 1
    await policy.evaluate(available)
    assert policy.target == 0
    clock.now += 1
    pressure(policy)
    assert policy.seconds_until_evaluation() == 0
    await policy.evaluate(available)
    assert policy.target == 0
    clock.now += 30
    policy.record(hit=True)
    await policy.evaluate(available)
    assert policy.target == 1
    assert policy.seconds_until_evaluation() == 30
    assert "requests=3 hits=2 misses=1" in caplog.text and "reason=sustained_misses" in caplog.text
    clock.now += 30
    pressure(policy)
    clock.now += 30
    pressure(policy)
    clock.now += 30
    await policy.evaluate(available)
    assert policy.target == 1


@pytest.mark.anyio
async def test_samples_and_misses_must_qualify_in_each_of_two_consecutive_windows():
    """An undersampled, all-hit or empty window breaks the growth signal."""
    clock = Clock()
    policy = PoolPolicy(0, minimum=1, maximum=3, monotonic=clock)
    for hits in [(False, True), (False, True, True), (True, True, True), (False, True, True), (), (False, True, True)]:
        for hit in hits:
            policy.record(hit=hit)
        clock.now += 30
        await policy.evaluate(available)
        assert policy.target == 1
    pressure(policy)
    clock.now += 30
    await policy.evaluate(available)
    assert policy.target == 2


@pytest.mark.anyio
async def test_idle_cooldown_long_pause_and_lower_bound():
    """Apply at most one real change per cooldown and resume in constant time after a pause."""
    clock = Clock()
    policy = PoolPolicy(0, minimum=1, maximum=4, monotonic=clock, window_seconds=10, cooldown_seconds=40)
    for _ in range(6):
        pressure(policy)
        clock.now += 10
        await policy.evaluate(available)
    assert policy.target == 3
    clock.now += 20
    await policy.evaluate(available)
    assert policy.target == 3
    clock.now += 10**9
    await policy.evaluate(available)
    assert policy.target == 2
    clock.now += 40
    await policy.evaluate(available)
    assert policy.target == 1
    clock.now += 100
    await policy.evaluate(available)
    assert policy.target == 1


@pytest.mark.anyio
async def test_inhibited_growth_can_resume_without_charging_or_logging_error(caplog):
    """Only the current proposed target with known headroom authorizes growth."""
    clock = Clock()
    policy = PoolPolicy(0, minimum=1, maximum=3, monotonic=clock)
    caplog.set_level(logging.INFO)
    capacity = iter((False, LifecycleStoreError(), True))

    async def headroom(target):
        """Distinguish budget refusal, a backend fault, and later capacity for two."""
        assert target == 2
        outcome = next(capacity)
        if isinstance(outcome, LifecycleStoreError):
            raise outcome from RuntimeError("sensitive backend detail")
        return outcome

    for target in (1, 1, 1, 2):
        pressure(policy)
        clock.now += 30
        await policy.evaluate(headroom)
        assert policy.target == target
    assert "reason=capacity" in caplog.text and "reason=capacity_unknown" in caplog.text
    assert "sensitive backend detail" not in caplog.text


@pytest.mark.anyio
@pytest.mark.parametrize("fixed_size", [0, 2])
async def test_fixed_policy_never_resizes_or_schedules_a_window(fixed_size):
    """Retain fixed disabled/enabled behavior under demand and elapsed idle time."""
    clock = Clock()
    policy = PoolPolicy(fixed_size, monotonic=clock)
    pressure(policy)
    clock.now += 10**9
    await policy.evaluate(available)
    assert policy.target == fixed_size and policy.enabled == bool(fixed_size)
    assert not policy.adaptive and math.isinf(policy.seconds_until_evaluation())


@pytest.mark.anyio
async def test_decimal_window_boundaries_schedule_the_next_tick():
    """Closing exactly ten 100-ms windows must leave one full interval until wakeup."""
    clock = Clock()
    policy = PoolPolicy(0, minimum=0, maximum=1, monotonic=clock, window_seconds=0.1)
    clock.now += 1
    await policy.evaluate(available)
    assert policy.seconds_until_evaluation() == pytest.approx(0.1)


def test_largest_finite_window_retains_a_representable_timer():
    """Converting very large durations to monotonic ticks must preserve a finite delay."""
    clock = Clock()
    policy = PoolPolicy(0, minimum=0, maximum=1, monotonic=clock, window_seconds=sys.float_info.max)
    policy.record(hit=False)
    assert policy.seconds_until_evaluation() == sys.float_info.max
