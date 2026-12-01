"""Adaptive reconciliation races with real SQLite reservations and concurrent creates."""

import asyncio

import pytest

from control_plane.domain.errors import SandboxResourceBudgetExceeded
from control_plane.domain.resources import ResourceBudget
from control_plane.domain.sandbox import SandboxCreateOptions
from control_plane.services.sandbox_service import SandboxService
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import WorkspaceRuntime
from control_plane.tests.pool_clock import ManualPoolClock
from control_plane.tests.services.test_warm_pool import PoolProbe, ledger, running_pool, wait_pool


pytestmark = pytest.mark.anyio


@pytest.fixture
async def store(tmp_path):
    """Give each scenario a fresh SQLite database and independent reservation ledger."""
    result = SQLiteLifecycleStore(tmp_path / "adaptive.sqlite3")
    await result.initialize()
    return result


async def miss_then_close(service, clock):
    """Drive one matching cold request and free its reservation before sampling headroom."""
    created = await service.create()
    await service.delete(created.sandbox_id, delete_workspace=True)
    summary = await clock.close_window(service)
    assert "requests=1" in summary and "hits=0" in summary and "misses=1" in summary


def limited_service(store, runtime, clock):
    """Allow concurrent cold admissions but room for exactly one default sandbox transaction."""
    return SandboxService(
        runtime, store, warm_pool_min_size=0, warm_pool_max_size=1, warm_pool_min_samples=1,
        monotonic=clock, max_concurrent_creates=8, max_instances=8,
        resource_budget=ResourceBudget(cpu_millis=1500, memory_mib=320, pids=96, containers=2),
        agent_probe=PoolProbe(runtime),
    )


@pytest.mark.parametrize("claim_wins", [True, False], ids=["claim-first", "shrink-first"])
async def test_claim_and_adaptive_shrink_compete_for_exact_ready_owner(store, caplog, monkeypatch, claim_wins):
    """Both CAS orders preserve one charge and keep cleanup away from handed-off instances."""
    clock = ManualPoolClock(caplog)
    runtime = WorkspaceRuntime()
    service = limited_service(store, runtime, clock)
    cleaning, release, settled = asyncio.Event(), asyncio.Event(), asyncio.Event()
    transition = store.set_pool_state

    async def gated_transition(sandbox_id, txn, *, expected_state, state):
        """Pause immediately before or after the real shrink CAS, retaining its actual result."""
        if (expected_state, state) != ("ready", "cleaning"):
            return await transition(sandbox_id, txn, expected_state=expected_state, state=state)
        if claim_wins:
            cleaning.set()
            await release.wait()
        changed = await transition(sandbox_id, txn, expected_state=expected_state, state=state)
        if not claim_wins:
            cleaning.set()
            await release.wait()
        settled.set()
        return changed

    monkeypatch.setattr(store, "set_pool_state", gated_transition)
    async with running_pool(service):
        await miss_then_close(service, clock)
        await miss_then_close(service, clock)
        sid, txn = await wait_pool(store)
        charge = [(sid, txn, 1500, 320, 96, 2)]
        assert ledger(store) == charge
        try:
            await clock.close_window(service)
            await clock.close_window(service)
            await asyncio.wait_for(cleaning.wait(), 5)
            requests = await asyncio.gather(*(service.create() for _ in range(4)), return_exceptions=True)
            delivered = [r.sandbox_id for r in requests if not isinstance(r, BaseException)]
            assert delivered == ([sid] if claim_wins else [])
            assert sum(isinstance(r, SandboxResourceBudgetExceeded) for r in requests) == 4 - len(delivered)
            assert ledger(store) == charge
        finally:
            release.set()
        await asyncio.wait_for(settled.wait(), 5)
        if claim_wins:
            assert (await service.get_endpoint(sid)).auth_required
            assert (await service.list_sandboxes()).items[0].sandbox_id == sid
            assert ledger(store) == charge
        else:
            async with asyncio.timeout(5):
                while await store.get_pool_entries():
                    await asyncio.sleep(0.01)
            assert ledger(store) == []
            assert (await service.list_sandboxes()).items == ()
    assert (sid in runtime.instances) == claim_wins
    assert ((sid, True) in runtime.deletions) != claim_wins
    # Two cold samples and one physical warm member were the only runtime provisions.
    assert len(runtime.specs) == 3


async def test_foreground_can_take_last_budget_after_adaptive_growth_decision(store, caplog, monkeypatch):
    """The fill's atomic prewrite rechecks current headroom after a successful growth decision."""
    clock = ManualPoolClock(caplog)
    runtime = WorkspaceRuntime()
    service = limited_service(store, runtime, clock)
    prewrite, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()
    create = store.create

    async def gated_fill(record, **kwargs):
        """Hold the fill outside the actual SQLite transaction while a cold create commits."""
        if not kwargs.get("pool_target"):
            return await create(record, **kwargs)
        prewrite.set()
        await release.wait()
        try:
            return await create(record, **kwargs)
        finally:
            finished.set()

    monkeypatch.setattr(store, "create", gated_fill)
    async with running_pool(service):
        try:
            await miss_then_close(service, clock)
            await miss_then_close(service, clock)
            await asyncio.wait_for(prewrite.wait(), 5)
            foreground = await service.create()
        finally:
            release.set()
        await asyncio.wait_for(finished.wait(), 5)
        assert await store.get_pool_entries() == []
        assert [row[0] for row in ledger(store)] == [foreground.sandbox_id]
        assert list(runtime.instances) == [foreground.sandbox_id]
        assert len(runtime.specs) == 3


async def test_custom_environment_and_workspace_do_not_drive_adaptive_growth(store, caplog):
    """Two windows of incompatible foreground traffic leave the default profile's demand at zero."""
    runtime = WorkspaceRuntime()
    clock = ManualPoolClock(caplog)
    service = SandboxService(
        runtime, store, warm_pool_min_size=0, warm_pool_max_size=1, warm_pool_min_samples=1,
        environment_names=("basic", "tools"), monotonic=clock, agent_probe=PoolProbe(runtime),
    )
    async with running_pool(service):
        workspace = await service.create_workspace()
        for _ in range(2):
            custom = await service.create(SandboxCreateOptions(environment="tools"))
            mounted = await service.create(SandboxCreateOptions(workspace_id=workspace.workspace_id))
            assert runtime.instances[custom.sandbox_id].environment == "tools"
            assert runtime.instances[mounted.sandbox_id].workspace.workspace_id == workspace.workspace_id
            await service.delete(custom.sandbox_id, delete_workspace=True)
            await service.delete(mounted.sandbox_id)
            assert "requests=0 hits=0 misses=0" in await clock.close_window(service)
        await service.delete_workspace(workspace.workspace_id)
        assert await store.get_pool_entries() == []
    assert len(runtime.specs) == 4 and ledger(store) == []
    assert "warm_pool_decision " not in caplog.text


async def test_adaptive_minimum_does_not_prepare_or_claim_anonymous_instances(store, caplog):
    """Disabling instance authentication preserves cold anonymous creation even with a positive minimum."""
    runtime = WorkspaceRuntime()
    clock = ManualPoolClock(caplog)
    service = SandboxService(
        runtime, store, warm_pool_min_size=1, warm_pool_max_size=2, warm_pool_min_samples=1,
        instance_auth_enabled=False, monotonic=clock, agent_probe=PoolProbe(runtime),
    )
    users = []
    async with running_pool(service):
        for _ in range(3):
            result = await service.create()
            users.append(result.sandbox_id)
            endpoint = await service.get_endpoint(result.sandbox_id)
            assert endpoint.auth_required is False and endpoint.access_token is None
            assert await store.get_credential(result.sandbox_id, runtime.instances[result.sandbox_id].transaction_id) is None
            clock.now += clock.window_seconds
            service._warm_pool.wake()
        assert await store.get_pool_entries() == []
    assert [spec.sandbox_id for spec in runtime.specs] == users
    assert set(users) == {row[0] for row in ledger(store)}
    assert "warm_pool_decision " not in caplog.text
