"""Background warm pool ownership, shutdown and refill scheduling."""

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from control_plane.domain.maintenance import SandboxResourceInspection
from control_plane.services.pool_policy import PoolPolicy
from control_plane.services.warm_pool import WarmPool


@pytest.mark.anyio
async def test_warm_pool_shutdown_settles_prepare_before_returning():
    """Lifespan must still own the RunLock until an already submitted prepare finishes."""
    store = AsyncMock()
    store.get_pool_entries.return_value = []
    entered, released = asyncio.Event(), asyncio.Event()

    async def prepare():
        """Keep a single preparation in flight across shutdown."""
        entered.set()
        await released.wait()

    worker = WarmPool(store, AsyncMock(), AsyncMock(), PoolPolicy(1), prepare,
                      has_headroom=AsyncMock(), on_ready=Mock())
    await worker.start()
    await asyncio.wait_for(entered.wait(), 1)
    stop = asyncio.create_task(worker.stop())
    try:
        await asyncio.sleep(0)
        assert not stop.done()
        worker.wake()
        assert not stop.done()
    finally:
        released.set()
        await asyncio.wait_for(stop, 1)
    store.reset_pool_ready.assert_awaited_once_with()
    assert store.get_pool_entries.await_count == 1


@pytest.mark.anyio
async def test_warm_pool_prepare_failures_back_off_even_when_woken(monkeypatch):
    """Claims may wake idle refill but cannot turn repeated preparation failures into a spin."""
    from control_plane.services import warm_pool

    monkeypatch.setattr(warm_pool, "_MIN_BACKOFF", 0.05)
    store = AsyncMock()
    store.get_pool_entries.return_value = []
    first, second = asyncio.Event(), asyncio.Event()
    attempts = []

    async def prepare():
        """Record actual calls only, with a predictable unavailable runtime."""
        attempts.append(asyncio.get_running_loop().time())
        (first if len(attempts) == 1 else second).set()
        raise RuntimeError("unavailable")

    worker = WarmPool(store, AsyncMock(), AsyncMock(), PoolPolicy(1), prepare,
                      has_headroom=AsyncMock(), on_ready=Mock())
    await worker.start()
    try:
        await asyncio.wait_for(first.wait(), 1)
        for _ in range(10):
            worker.wake()
            await asyncio.sleep(0)
        await asyncio.wait_for(second.wait(), 1)
        assert attempts[1] - attempts[0] >= 0.045
    finally:
        await worker.stop()


@pytest.mark.anyio
async def test_warm_pool_drain_waits_for_late_creation_of_orphan(monkeypatch):
    """An absent lifecycle row and empty scan cannot release an unfinished transaction."""
    from control_plane.services import warm_pool

    monkeypatch.setattr(warm_pool, "_MIN_BACKOFF", 0.01)
    store, runtime = AsyncMock(), AsyncMock()
    store.get.return_value = None
    store.get_pool_entries.return_value = [("sid", "txn", "cleaning")]
    store.creation_in_progress.return_value = True
    first_scan, late_arrival, released = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def inspect(sandbox_id, *, expected_transaction_id):
        """Simulate a daemon create that appears after the first empty inventory."""
        assert (sandbox_id, expected_transaction_id) == ("sid", "txn")
        if not first_scan.is_set():
            first_scan.set()
            return SandboxResourceInspection(sandbox_id, "not_found", "resources_not_found")
        await late_arrival.wait()
        return SandboxResourceInspection(sandbox_id, "all_present", "resources_present")

    async def settle(sandbox_id, transaction_id, *, cleaned):
        """Model the durable ownership marker, released only after exact Docker cleanup."""
        assert (sandbox_id, transaction_id) == ("sid", "txn")
        if cleaned:
            runtime.delete.assert_awaited_once_with("sid", expected_transaction_id="txn", delete_workspace=True)
            store.get_pool_entries.return_value = []
            released.set()

    runtime.inspect_resources.side_effect = inspect
    store.settle_creation.side_effect = settle
    worker = WarmPool(store, runtime, AsyncMock(), PoolPolicy(0), AsyncMock(),
                      has_headroom=AsyncMock(), on_ready=Mock())
    await worker.start()
    try:
        await asyncio.wait_for(first_scan.wait(), 1)
        runtime.delete.assert_not_awaited()
        store.settle_creation.assert_not_awaited()
        late_arrival.set()
        await asyncio.wait_for(released.wait(), 1)
    finally:
        late_arrival.set()
        await worker.stop()
    assert [call.kwargs["cleaned"] for call in store.settle_creation.await_args_list] == [False, True]


@pytest.mark.anyio
async def test_adaptive_pool_worker_waits_at_zero_and_grows_under_same_run():
    """A running worker at zero observes completed demand windows and calls the shared provisioner."""
    now = 0.0
    policy = PoolPolicy(0, minimum=0, maximum=1, monotonic=lambda: now, min_samples=1)
    prepared = asyncio.Event()
    store = AsyncMock()
    store.get_pool_entries.return_value = []

    async def prepare():
        """Record the worker's observed target without submitting fake Docker operations."""
        assert policy.target == 1
        prepared.set()
        return False

    pool = WarmPool(store, AsyncMock(), AsyncMock(), policy, prepare,
                    has_headroom=AsyncMock(return_value=True), on_ready=lambda: None)
    await pool.start()
    try:
        policy.record(False)
        now = 30.0
        policy.record(False)
        now = 60.0
        pool.wake()
        await asyncio.wait_for(prepared.wait(), 2)
    finally:
        await pool.stop()
