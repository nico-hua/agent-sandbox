"""FIFO creation admission, early pool handoffs, and resource-free bounded waits."""

import asyncio
from contextlib import asynccontextmanager

import httpx
import pytest

from control_plane.domain import errors
from control_plane.domain.resources import ResourceBudget
from control_plane.domain.sandbox import SandboxCreateOptions
from control_plane.services.sandbox_service import SandboxService
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import WorkspaceRuntime, create_test_app
from control_plane.tests.http_assertions import assert_failure
from control_plane.tests.pool_clock import ManualPoolClock
from control_plane.tests.services.test_create_admission import AdmissionHarness
from control_plane.tests.services.test_warm_pool import PoolProbe, running_pool, wait_pool

pytestmark = pytest.mark.anyio


async def at_depth(service, expected):
    """Wait until the specified number of foreground requests actually occupy queue places."""
    async with asyncio.timeout(2):
        while service._admission.depth != expected:
            await asyncio.sleep(0)


@asynccontextmanager
async def occupied_slot(harness):
    """Keep the real foreground admission slot owned through controlled Runtime creation."""
    owner, = await harness.start(1)
    try:
        yield
    finally:
        harness.runtime.release.set()
        await owner


async def test_fifo_full_cancel_and_reuse():
    """An abandoned queue seat is reusable, with FIFO ordering and no identity allocation while waiting."""
    h = AdmissionHarness(max_concurrent_creates=1, create_queue_size=2)
    async with occupied_slot(h):
        first = asyncio.create_task(h.service.create(SandboxCreateOptions(ttl_seconds=51)))
        await at_depth(h.service, 1)
        abandoned = asyncio.create_task(h.service.create(SandboxCreateOptions(ttl_seconds=52)))
        await at_depth(h.service, 2)
        with pytest.raises(errors.SandboxCreateQueueFull):
            await h.service.create()
        abandoned.cancel()
        with pytest.raises(asyncio.CancelledError):
            await abandoned
        last = asyncio.create_task(h.service.create(SandboxCreateOptions(ttl_seconds=53)))
        await at_depth(h.service, 2)
        assert h.identity.call_count == h.transaction.call_count == h.clock.call_count == 1
        assert len(h.store.records) == 1
        with pytest.raises(errors.SandboxCreateCapacityExceeded):
            await h.service._create_with_admission(SandboxCreateOptions(), pool_target=1)
    one, two = await asyncio.gather(first, last)
    assert [spec.sandbox_id for spec in h.runtime.specs[1:]] == [one.sandbox_id, two.sandbox_id]
    assert [(r.expires_at - r.created_at).total_seconds() for r in (one, two)] == [51, 53]
    assert h.runtime.peak == 1 and h.service._admission.depth == 0


async def test_timeout_and_full_http_responses_have_distinct_reasons():
    """A queue deadline affects only its waiter, using a separate fixed 429 from a full FIFO."""
    h = AdmissionHarness()
    app = create_test_app(h.runtime, store=h.store, max_concurrent_creates=1, create_queue_size=1,
                          create_queue_timeout_seconds=0.1)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as http:
        owner = asyncio.create_task(http.post("/v1/sandboxes"))
        try:
            await asyncio.wait_for(h.runtime.entered.get(), 2)
            waiting = asyncio.create_task(http.post("/v1/sandboxes"))
            await at_depth(app.state.service, 1)
            full = await http.post("/v1/sandboxes")
            expired = await waiting
            assert full.status_code == expired.status_code == 429
            assert_failure(full, "sandbox creation queue full")
            assert_failure(expired, "sandbox creation queue wait timed out")
            assert len(h.store.records) == 1 and app.state.service._admission.depth == 0
        finally:
            h.runtime.release.set()
            await owner
        assert (await http.post("/v1/sandboxes")).status_code == 200


async def test_shutdown_releases_waiters_before_restarting_service():
    """Stopping clears queued requests while admitted creation finishes with its original identity."""
    h = AdmissionHarness(max_concurrent_creates=1, create_queue_size=2)
    async with occupied_slot(h):
        pending = asyncio.create_task(h.service.create())
        await at_depth(h.service, 1)
        await h.service.stop_warm_pool()
        await h.service.start_warm_pool()
        with pytest.raises(errors.SandboxCreateCapacityExceeded):
            await pending
        assert h.identity.call_count == 1 and h.service._admission.depth == 0
    assert (await h.service.create()).sandbox_id in h.store.records
    await h.service.stop_warm_pool()


@pytest.mark.parametrize(("limits", "failure"), [
    ({"max_instances": 1}, errors.SandboxInstanceLimitExceeded),
    ({"resource_budget": ResourceBudget(cpu_millis=1500)}, errors.SandboxResourceBudgetExceeded),
])
async def test_queued_hard_capacity_is_reported_on_first_admitted_attempt(tmp_path, limits, failure):
    """SQLite rejects an admitted request at its actual hard limit without another queue interval."""
    store = SQLiteLifecycleStore(tmp_path / "limits.sqlite3")
    await store.initialize()
    runtime = WorkspaceRuntime()
    runtime.block_create = True
    service = SandboxService(runtime, store, max_concurrent_creates=1, create_queue_size=2, **limits)
    owner = asyncio.create_task(service.create())
    try:
        await asyncio.wait_for(runtime.create_entered.wait(), 2)
        waiting = asyncio.create_task(service.create())
        await at_depth(service, 1)
    finally:
        runtime.create_release.set()
        await owner
    with pytest.raises(failure):
        await asyncio.wait_for(waiting, 1)
    assert len(runtime.specs) == len((await service.list_sandboxes()).items) == 1
    assert service._admission.depth == 0


async def test_ready_bypasses_incompatible_head_and_serves_oldest_compatible(tmp_path, caplog):
    """A ready publication bypasses a workspace waiter only for the oldest matching request."""
    store = SQLiteLifecycleStore(tmp_path / "queue.sqlite3")
    await store.initialize()
    runtime = WorkspaceRuntime()
    probe = PoolProbe(runtime)
    ready_started, publish = asyncio.Event(), asyncio.Event()
    check = probe.check_authenticated

    async def blocked_check(endpoint, token):
        """Keep the original private instance in the preparing state until the queue is occupied."""
        ready_started.set()
        await publish.wait()
        await check(endpoint, token)

    probe.check_authenticated = blocked_check
    clock = ManualPoolClock(caplog)
    service = SandboxService(runtime, store, warm_pool_min_size=1, warm_pool_max_size=1, agent_probe=probe,
                             monotonic=clock, max_concurrent_creates=1, create_queue_size=3)
    async with running_pool(service):
        await asyncio.wait_for(ready_started.wait(), 2)
        pool_id, _ = await wait_pool(store, "preparing")
        runtime.block_create = True
        runtime.create_entered.clear()
        other = SandboxCreateOptions(environment="python")
        owner = asyncio.create_task(service.create(other))
        try:
            await asyncio.wait_for(runtime.create_entered.wait(), 2)
            workspace = await service.create_workspace()
            waiting = asyncio.create_task(service.create(SandboxCreateOptions(workspace_id=workspace.workspace_id)))
            await at_depth(service, 1)
            first = asyncio.create_task(service.create(SandboxCreateOptions(ttl_seconds=73)))
            await at_depth(service, 2)
            second = asyncio.create_task(service.create(SandboxCreateOptions(ttl_seconds=91)))
            await at_depth(service, 3)
            assert (await service.get_workspace(workspace.workspace_id)).sandbox_id is None
            publish.set()
            assert (await asyncio.wait_for(first, 2)).sandbox_id == pool_id
            assert not waiting.done() and not second.done()
        finally:
            publish.set()
            runtime.create_release.set()
            await owner
        await asyncio.gather(waiting, second)
        assert "requests=2 hits=0 misses=2" in await clock.close_window(service)
        assert [s.workspace is not None for s in runtime.specs[2:4]] == [True, False]


async def test_client_disconnect_releases_seat_without_creating():
    """An abandoned transport withdraws its waiter and another request can use that seat."""
    h = AdmissionHarness(max_concurrent_creates=1, create_queue_size=1)
    disconnected = asyncio.Event()
    async with occupied_slot(h):
        waiting = asyncio.create_task(h.service.create(wait_for_disconnect=disconnected.wait))
        await at_depth(h.service, 1)
        disconnected.set()
        with pytest.raises(errors.SandboxCreateClientDisconnected):
            await asyncio.wait_for(waiting, 2)
        assert h.service._admission.depth == 0 and h.identity.call_count == 1
        next_request = asyncio.create_task(h.service.create())
        await at_depth(h.service, 1)
    assert (await next_request).sandbox_id in h.store.records


async def test_ready_claim_leaves_queue_seat_available_while_cold_is_full(tmp_path, monkeypatch, caplog):
    """An in-flight handoff leaves the only seat free for an incompatible workspace or cold request."""
    store = SQLiteLifecycleStore(tmp_path / "initial-claim.sqlite3")
    await store.initialize()
    runtime = WorkspaceRuntime()
    service = SandboxService(runtime, store, warm_pool_size=1, agent_probe=PoolProbe(runtime),
                             max_concurrent_creates=1, create_queue_size=1)
    caplog.set_level("INFO", logger="control_plane.services.create_queue")
    async with running_pool(service):
        ready, _ = await wait_pool(store)
        runtime.block_create = True
        runtime.create_entered.clear()
        cold = SandboxCreateOptions(environment="node")
        owner = asyncio.create_task(service.create(cold))
        entered, acknowledge = asyncio.Event(), asyncio.Event()
        claim = store.claim_pool

        async def committed_claim(now, ttl_seconds):
            """Hold the SQLite acknowledgement after transferring a real ready entry."""
            result = await claim(now, ttl_seconds)
            entered.set()
            await acknowledge.wait()
            return result

        monkeypatch.setattr(store, "claim_pool", committed_claim)
        try:
            await asyncio.wait_for(runtime.create_entered.wait(), 2)
            receiving = asyncio.create_task(service.create())
            await asyncio.wait_for(entered.wait(), 2)
            assert service._admission.depth == 0
            waiting = asyncio.create_task(service.create(cold))
            await at_depth(service, 1)
            with pytest.raises(errors.SandboxCreateQueueFull):
                await service.create(cold)
            acknowledge.set()
            assert (await receiving).sandbox_id == ready and not waiting.done()
            assert sum("create_queued " in r.getMessage() for r in caplog.records) == 1
        finally:
            acknowledge.set()
            runtime.create_release.set()
            await owner
        await waiting


async def test_wait_deadline_and_disconnect_allow_submitted_ready_claim_to_settle(tmp_path, monkeypatch):
    """An already-committed queued handoff survives expiry and disconnect until its acknowledgement."""
    store = SQLiteLifecycleStore(tmp_path / "delayed-claim.sqlite3")
    await store.initialize()
    runtime = WorkspaceRuntime()
    probe = PoolProbe(runtime)
    preparing, publish = asyncio.Event(), asyncio.Event()
    check = probe.check_authenticated

    async def blocked_publish(endpoint, token):
        """Expose the original preparing member so a matching user first waits for publication."""
        preparing.set()
        await publish.wait()
        await check(endpoint, token)

    probe.check_authenticated = blocked_publish
    service = SandboxService(runtime, store, warm_pool_size=1, agent_probe=probe, max_concurrent_creates=1,
                             create_queue_size=1, create_queue_timeout_seconds=0.2)
    claim = store.claim_pool
    committed, acknowledge, disconnected = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def delayed_claim(now, ttl_seconds):
        """Return initial misses promptly, then hold the acknowledgement of a successful write."""
        row = await claim(now, ttl_seconds)
        if row is not None:
            committed.set()
            await acknowledge.wait()
        return row

    monkeypatch.setattr(store, "claim_pool", delayed_claim)
    async with running_pool(service):
        try:
            await asyncio.wait_for(preparing.wait(), 2)
            sid, _ = await wait_pool(store, "preparing")
            runtime.block_create = True
            runtime.create_entered.clear()
            owner = asyncio.create_task(service.create(SandboxCreateOptions(environment="node")))
            await asyncio.wait_for(runtime.create_entered.wait(), 2)
            oldest = asyncio.create_task(service.create(wait_for_disconnect=disconnected.wait))
            await at_depth(service, 1)
            publish.set()
            await asyncio.wait_for(committed.wait(), 2)
            disconnected.set()
            with pytest.raises(errors.SandboxCreateQueueFull):
                await service.create()
            done, _ = await asyncio.wait({oldest}, timeout=0.25)
            assert not done
        finally:
            publish.set()
            acknowledge.set()
            runtime.create_release.set()
        assert (await oldest).sandbox_id == sid
        await owner
        assert await store.get(sid) is not None and service._admission.depth == 0


async def test_overlapping_claims_count_all_preexisting_ready_handoffs_as_hits(tmp_path, monkeypatch, caplog):
    """Serializing first claim opportunities never fabricates misses for stock already published."""
    store = SQLiteLifecycleStore(tmp_path / "overlap.sqlite3")
    await store.initialize()
    runtime = WorkspaceRuntime()
    clock = ManualPoolClock(caplog)
    service = SandboxService(runtime, store, warm_pool_min_size=3, warm_pool_max_size=3,
                             agent_probe=PoolProbe(runtime), monotonic=clock,
                             max_concurrent_creates=1, create_queue_size=3)
    async with running_pool(service):
        async with asyncio.timeout(3):
            while len(ready := [sid for sid, _, state in await store.get_pool_entries() if state == "ready"]) < 3:
                await asyncio.sleep(0.01)
        claim = store.claim_pool
        started, allow = asyncio.Event(), asyncio.Event()

        async def gated_claim(now, ttl_seconds):
            """Hold the oldest request while two compatible callers register for existing stock."""
            started.set()
            await allow.wait()
            return await claim(now, ttl_seconds)

        monkeypatch.setattr(store, "claim_pool", gated_claim)
        oldest = asyncio.create_task(service.create())
        try:
            await asyncio.wait_for(started.wait(), 2)
            others = [asyncio.create_task(service.create()) for _ in range(2)]
            await at_depth(service, 2)
        finally:
            allow.set()
        leases = await asyncio.gather(oldest, *others)
        assert set(ready) == {r.sandbox_id for r in leases}
        assert "requests=3 hits=3 misses=0" in await clock.close_window(service)


async def test_spare_cold_slot_remains_usable_during_older_ready_probe(tmp_path, monkeypatch):
    """An older uncertain handoff keeps its cold entitlement while another free slot serves cold work."""
    store = SQLiteLifecycleStore(tmp_path / "spare.sqlite3")
    await store.initialize()
    runtime = WorkspaceRuntime()
    service = SandboxService(runtime, store, warm_pool_size=1, agent_probe=PoolProbe(runtime),
                             max_concurrent_creates=2, create_queue_size=1, create_queue_timeout_seconds=0.1)
    async with running_pool(service):
        sid, _ = await wait_pool(store)
        claim = store.claim_pool
        started, allow = asyncio.Event(), asyncio.Event()

        async def gated_claim(now, ttl_seconds):
            """Keep the handoff pending without touching either local provisioning slot."""
            started.set()
            await allow.wait()
            return await claim(now, ttl_seconds)

        monkeypatch.setattr(store, "claim_pool", gated_claim)
        oldest = asyncio.create_task(service.create())
        try:
            await asyncio.wait_for(started.wait(), 2)
            concurrent = await asyncio.wait_for(service.create(SandboxCreateOptions(environment="node")), 1)
            assert concurrent.sandbox_id != sid and service._admission.depth == 0
        finally:
            allow.set()
            assert (await oldest).sandbox_id == sid
