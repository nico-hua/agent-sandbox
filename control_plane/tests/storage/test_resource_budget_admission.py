"""Resource reservations across independent SQLite connections and actual Service workflows."""

import asyncio
import sqlite3
import threading
from contextlib import closing
from dataclasses import replace
from datetime import timedelta

import httpx
import pytest

from control_plane.domain import errors
from control_plane.domain.resources import ResourceBudget, ResourceCost
from control_plane.domain.sandbox import (
    SandboxCreateOptions, SandboxLifecycleRecord, SandboxNetwork, SandboxResources,
)
from control_plane.services.sandbox_service import SandboxService
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import (
    FIXED_SANDBOX_ID, FIXED_TRANSACTION_ID, RECOVERY_NOW, ControlledRuntime,
    FaultStore, RecoveryRuntime, WorkspaceRuntime, create_test_app,
)
from control_plane.tests.http_assertions import assert_failure, failure_body


DEFAULT_BUDGET = ResourceBudget(cpu_millis=1500, memory_mib=320, pids=96, containers=2)


@pytest.mark.anyio
async def test_restart_with_unconfirmed_docker_submission_preserves_pending(tmp_path):
    """A timed-out submission may still complete after an empty runtime inspection."""
    path = tmp_path / "uncertain.sqlite3"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    runtime = WorkspaceRuntime()
    runtime.create_error = RuntimeError("submission acknowledgement lost")
    service = SandboxService(runtime, store, resource_budget=DEFAULT_BUDGET)
    with pytest.raises(errors.SandboxCreateUncertain) as failure:
        await service.create()
    item = await store.get(failure.value.sandbox_id)
    peer = SandboxService(runtime, SQLiteLifecycleStore(path), resource_budget=DEFAULT_BUDGET)
    with pytest.raises(errors.SandboxMetadataConflict):
        await peer.delete(item.sandbox_id)
    assert await store.get(item.sandbox_id) == item
    with pytest.raises(errors.SandboxResourceBudgetExceeded):
        await peer.create()
    # Offline operator established the original request has finished; its
    # resources still need a new exact deletion before capacity can be reused.
    await store.settle_creation(item.sandbox_id, item.transaction_id, cleaned=False)
    await peer.delete(item.sandbox_id)
    runtime.create_error = None
    await peer.create()


def reservations(path):
    """Read durable identity and cost using a fresh connection, including orphan reservations."""
    with closing(sqlite3.connect(path)) as db:
        return db.execute(
            "SELECT sandbox_id, transaction_id, cpu_millis, memory_mib, pids, containers "
            "FROM resource_reservations ORDER BY sandbox_id, transaction_id"
        ).fetchall()


@pytest.mark.anyio
async def test_full_budget_and_write_lock_have_distinct_http_errors(tmp_path):
    """Admission returns a capacity error only after obtaining the write transaction."""
    path = tmp_path / "budget.sqlite3"
    store = SQLiteLifecycleStore(path, lock_timeout=0)
    await store.initialize()
    runtime = WorkspaceRuntime()
    app = create_test_app(runtime, store=store, budget_containers=2, reaper_enabled=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://control") as client:
        assert (await client.post("/v1/sandboxes")).status_code == 200
        allocated = reservations(path)
        with closing(sqlite3.connect(path)) as writer:
            writer.execute("BEGIN IMMEDIATE")
            locked = await client.post("/v1/sandboxes")
            assert locked.status_code == 503
            assert failure_body(locked)["message"] == "sandbox lifecycle metadata is unavailable"
        denied = await client.post("/v1/sandboxes")
        assert denied.status_code == 429
        assert_failure(denied, "sandbox resource budget exceeded")
        assert reservations(path) == allocated and len(runtime.specs) == 1


@pytest.mark.anyio
async def test_competing_workspace_creates_share_last_resource_budget(tmp_path):
    """Two SQLite writers contend for exactly one bundle and only the winner calls Runtime."""
    gate = threading.Barrier(2)

    class RacingStore(SQLiteLifecycleStore):
        """Synchronize real SQLite writers immediately before workspace prewrite."""

        def _create_with_workspace_sync(self, *args, **kwargs):
            """Hold each worker until both requests have finished all earlier checks."""
            gate.wait(timeout=5)
            return super()._create_with_workspace_sync(*args, **kwargs)

    path = tmp_path / "budget.sqlite3"
    stores = [RacingStore(path), RacingStore(path)]
    await stores[0].initialize()
    runtime = WorkspaceRuntime()
    services = [SandboxService(runtime, store, resource_budget=DEFAULT_BUDGET) for store in stores]
    workspaces = [await service.create_workspace() for service in services]
    originals = [await stores[0].get_workspace(item.workspace_id) for item in workspaces]
    outcomes = await asyncio.gather(*(
        service.create(SandboxCreateOptions(workspace_id=workspace.workspace_id))
        for service, workspace in zip(services, workspaces, strict=True)
    ), return_exceptions=True)
    assert sum(isinstance(item, errors.SandboxResourceBudgetExceeded) for item in outcomes) == 1
    assert sum(not isinstance(item, BaseException) for item in outcomes) == 1
    assert len(runtime.specs) == 1
    spec = runtime.specs[0]
    assert reservations(path) == [(spec.sandbox_id, spec.transaction_id, 1500, 320, 96, 2)]
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT sandbox_id, transaction_id FROM endpoint_credentials").fetchall() == [
            (spec.sandbox_id, spec.transaction_id),
        ]
        assert db.execute("SELECT sandbox_id, management_state FROM lifecycle_records").fetchall() == [
            (spec.sandbox_id, "active"),
        ]
    for original, result in zip(originals, outcomes, strict=True):
        after = await stores[0].get_workspace(original.workspace_id)
        if isinstance(result, errors.SandboxResourceBudgetExceeded):
            assert after == original
        else:
            assert after.sandbox_id == result.sandbox_id == spec.sandbox_id
            assert after.version == original.version + 1


@pytest.mark.anyio
@pytest.mark.parametrize("dimension", ["cpu_millis", "memory_mib", "pids", "containers"])
@pytest.mark.parametrize("egress", [False, True], ids=["default-network", "egress"])
async def test_exact_and_one_unit_short_for_each_role_bundle(tmp_path, dimension, egress):
    """Changing just one ceiling from exact to one unit short rejects before any business write."""
    path = tmp_path / "budget.sqlite3"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    runtime = WorkspaceRuntime()
    options = SandboxCreateOptions(
        resources=SandboxResources(cpu_millis=750, memory_mib=384),
        network=SandboxNetwork(("example.org",) if egress else ()),
    )
    # Main 750/384/64, ingress 500/64/32, optional egress 500/128/32.
    values = (1750, 576, 128, 3) if egress else (1250, 448, 96, 2)
    budget = ResourceBudget(*values)
    short = replace(budget, **{dimension: getattr(budget, dimension) - 1})
    with pytest.raises(errors.SandboxResourceBudgetExceeded):
        await SandboxService(runtime, store, resource_budget=short).create(options)
    assert not runtime.specs and not reservations(path)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT count(*) FROM lifecycle_records").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM endpoint_credentials").fetchone() == (0,)
    await SandboxService(runtime, store, resource_budget=budget).create(options)
    spec, = runtime.specs
    assert reservations(path) == [(spec.sandbox_id, spec.transaction_id, *values)]


@pytest.mark.anyio
async def test_disabled_budget_tracks_cost_across_pause_restart_and_repeated_delete(tmp_path):
    """Preexisting reservations count after budgets are enabled and a repeated delete cannot free a peer."""
    path = tmp_path / "budget.sqlite3"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    runtime = WorkspaceRuntime()
    service = SandboxService(runtime, store)
    first, second = await service.create(), await service.create()
    before = reservations(path)
    assert len(before) == 2
    await service.pause(first.sandbox_id)
    assert (await service.get(first.sandbox_id)).status == "paused"
    assert reservations(path) == before

    reopened = SQLiteLifecycleStore(path)
    await reopened.initialize()
    limited = SandboxService(runtime, reopened, resource_budget=ResourceBudget(containers=2))
    with pytest.raises(errors.SandboxResourceBudgetExceeded):
        await limited.create()
    await limited.delete(second.sandbox_id)
    await limited.delete(second.sandbox_id)
    assert [row[0] for row in reservations(path)] == [first.sandbox_id]
    with pytest.raises(errors.SandboxResourceBudgetExceeded):
        await limited.create()
    await limited.delete(first.sandbox_id)
    assert reservations(path) == []
    replacement = await limited.create()
    assert [row[0] for row in reservations(path)] == [replacement.sandbox_id]


@pytest.mark.anyio
async def test_pending_recovery_keeps_original_reservation(tmp_path):
    """Recovery after a restart confirms the original charge exactly once without Runtime creation."""
    path = tmp_path / "budget.sqlite3"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    runtime = RecoveryRuntime()
    original = SandboxLifecycleRecord(
        FIXED_SANDBOX_ID, FIXED_TRANSACTION_ID, RECOVERY_NOW, RECOVERY_NOW + timedelta(minutes=5),
    )
    await store.create(original, cost=ResourceCost(1500, 320, 96, 2), budget=DEFAULT_BUDGET)
    runtime.records[original.sandbox_id] = original
    reopened = SQLiteLifecycleStore(path)
    await reopened.initialize()
    service = SandboxService(runtime, reopened, clock=lambda: RECOVERY_NOW, resource_budget=DEFAULT_BUDGET)
    assert (await service.recover_pending_once()).recovered == 1
    assert (await service.recover_pending_once()).items == ()
    assert reservations(path) == [(original.sandbox_id, original.transaction_id, 1500, 320, 96, 2)]
    with pytest.raises(errors.SandboxResourceBudgetExceeded):
        await service.create()
    assert runtime.specs == []


@pytest.mark.anyio
@pytest.mark.parametrize("cleanup_fails", [False, True], ids=["cleaned", "cleanup-failed"])
async def test_late_creation_after_manual_delete_keeps_budget_until_exact_cleanup(tmp_path, cleanup_fails):
    """A deleted pending row and cancellation cannot free capacity ahead of the late Runtime worker."""
    path = tmp_path / "budget.sqlite3"
    store = FaultStore(path)
    await store.initialize()
    runtime = ControlledRuntime(store)
    runtime.block_create = runtime.ignore_create_cancel = True
    service = SandboxService(runtime, store, resource_budget=DEFAULT_BUDGET)
    peer_runtime = WorkspaceRuntime()
    peer = SandboxService(peer_runtime, SQLiteLifecycleStore(path), resource_budget=DEFAULT_BUDGET)
    create = asyncio.create_task(service.create())
    try:
        await asyncio.wait_for(runtime.create_entered.wait(), 5)
        spec, = runtime.specs
        original = (spec.sandbox_id, spec.transaction_id, 1500, 320, 96, 2)
        await service.delete(spec.sandbox_id)
        assert await store.get(spec.sandbox_id) is None
        assert reservations(path) == [original]
        with pytest.raises(errors.SandboxMetadataConflict):
            await service.delete(spec.sandbox_id)
        assert runtime.expected_deletions == [(spec.sandbox_id, False, spec.transaction_id)]
        with pytest.raises(errors.SandboxResourceBudgetExceeded):
            await peer.create()
        assert not peer_runtime.specs

        create.cancel()
        await asyncio.wait_for(runtime.rollback_entered.wait(), 5)
        runtime.block_delete = True
        runtime.delete_entered.clear()
        if cleanup_fails:
            runtime.delete_error = errors.SandboxDeleteFailed(spec.sandbox_id)
        runtime.create_release.set()
        await asyncio.wait_for(runtime.delete_entered.wait(), 5)
        create.cancel()
        assert runtime.live_resources == {(spec.sandbox_id, spec.transaction_id)}
        assert reservations(path) == [original]
        with pytest.raises(errors.SandboxResourceBudgetExceeded):
            await peer.create()

        runtime.delete_release.set()
        with pytest.raises(errors.SandboxCleanupFailed if cleanup_fails else asyncio.CancelledError):
            await create
        assert runtime.expected_deletions[-1] == (spec.sandbox_id, True, spec.transaction_id)
        reopened = SQLiteLifecycleStore(path)
        await reopened.initialize()
        if cleanup_fails:
            assert reservations(path) == [original]
            with pytest.raises(errors.SandboxResourceBudgetExceeded):
                await SandboxService(peer_runtime, reopened, resource_budget=DEFAULT_BUDGET).create()
            runtime.delete_error = None
            await SandboxService(runtime, reopened, resource_budget=DEFAULT_BUDGET).delete(spec.sandbox_id)
            assert runtime.expected_deletions[-1][2] == spec.transaction_id
        assert not runtime.live_resources and reservations(path) == []
        await peer.create()
        assert len(peer_runtime.specs) == 1
    finally:
        runtime.create_release.set()
        runtime.delete_release.set()
        await asyncio.gather(create, return_exceptions=True)
