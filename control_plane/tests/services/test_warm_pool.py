"""Fixed-capacity pool behavior through normal lifecycle and HTTP entry points."""

import asyncio
import sqlite3
import threading
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import httpx
import pytest

from control_plane.domain import errors
from control_plane.domain.resources import ResourceBudget
from control_plane.domain.sandbox import SandboxCreateOptions, SandboxNetwork, SandboxResources
from control_plane.services.sandbox_service import SandboxService
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import WorkspaceRuntime, create_test_app


pytestmark = pytest.mark.anyio


class PoolProbe:
    """Emulate an Agent accepting only the original instance credential."""

    def __init__(self, runtime):
        """Keep authenticated checks observable without persisting the tokens in diagnostics."""
        self.runtime = runtime
        self.calls = 0

    async def check_authenticated(self, endpoint, token):
        """Require one of the current fake instances' nonempty tokens."""
        assert token and any(spec.access_token == token for spec in self.runtime.instances.values())
        self.calls += 1

    async def check(self, endpoint):
        """Answer normal user readiness after handoff."""


@asynccontextmanager
async def running_pool(service):
    """Start and stop the worker around each test, including failed assertions."""
    await service.start_warm_pool()
    try:
        yield service
    finally:
        await service.stop_warm_pool()


async def wait_pool(store, state="ready", *, exclude=None):
    """Wait for persisted readiness, excluding any member from a previous fill."""
    async with asyncio.timeout(8):
        while True:
            for sandbox_id, txn, actual in await store.get_pool_entries():
                if actual == state and sandbox_id != exclude:
                    return sandbox_id, txn
            await asyncio.sleep(0.01)


def ledger(store):
    """Read exact IDs and original charges in an independent connection."""
    with closing(sqlite3.connect(store.database_path)) as db:
        return db.execute(
            "SELECT sandbox_id, transaction_id, cpu_millis, memory_mib, pids, containers "
            "FROM resource_reservations ORDER BY sandbox_id"
        ).fetchall()


@pytest.fixture
async def store(tmp_path):
    """Use only the SQLite file owned by this test."""
    result = SQLiteLifecycleStore(tmp_path / "pool.sqlite3")
    await result.initialize()
    return result


async def test_default_disabled_and_empty_pool_cold_fallback(store):
    """An omitted pool setting never prepares resources and an empty enabled pool can cold-create."""
    runtime = WorkspaceRuntime()
    disabled = SandboxService(runtime, store)
    async with running_pool(disabled):
        assert not runtime.specs
        first = await disabled.create()
        assert await store.get_pool_entries() == []
    enabled = SandboxService(runtime, store, warm_pool_size=1, agent_probe=PoolProbe(runtime))
    # Hold the first fill in Runtime after its prewrite. A matching foreground request
    # sees the preparing row but has to allocate a different cold identity.
    runtime.block_create = True
    runtime.create_entered.clear()
    async with running_pool(enabled):
        try:
            await asyncio.wait_for(runtime.create_entered.wait(), 3)
            pool_id, _ = await wait_pool(store, "preparing")
            runtime.block_create = False
            second = await enabled.create()
            assert len({first.sandbox_id, pool_id, second.sandbox_id}) == 3
            assert len(runtime.specs) == 3
        finally:
            runtime.create_release.set()


async def test_concurrent_claim_full_ttl_and_original_allocation(store):
    """Only one requester receives the only ready ID, even while all four budgets are exhausted."""
    runtime = WorkspaceRuntime()
    probe = PoolProbe(runtime)
    now = datetime(2026, 12, 1, tzinfo=UTC)
    svc = SandboxService(runtime, store, warm_pool_size=1, clock=lambda: now, agent_probe=probe,
                         resource_budget=ResourceBudget(1500, 320, 96, 2))
    async with running_pool(svc):
        sandbox_id, txn = await wait_pool(store)
        physical = now
        original_charge = ledger(store)
        assert original_charge == [(sandbox_id, txn, 1500, 320, 96, 2)] and probe.calls >= 1
        now += timedelta(minutes=30)
        options = SandboxCreateOptions(ttl_seconds=97, environment="basic", resources=SandboxResources(),
                                       network=SandboxNetwork(()))
        results = await asyncio.gather(svc.create(options), svc.create(options), return_exceptions=True)
        (claim,) = [r for r in results if not isinstance(r, BaseException)]
        assert any(isinstance(r, errors.SandboxResourceBudgetExceeded) for r in results)
        assert (claim.sandbox_id, claim.created_at, claim.expires_at) == (sandbox_id, now, now + timedelta(seconds=97))
        assert len(runtime.specs) == 1 and ledger(store) == original_charge
        assert (await store.get(sandbox_id)).created_at == physical
        assert (await svc.get(sandbox_id)).created_at == now
        assert (await svc.get_endpoint(sandbox_id)).auth_required
        assert (await svc.list_sandboxes()).items[0].created_at == now
        await svc.delete(sandbox_id)
        assert (sandbox_id, False) in runtime.deletions


async def test_known_pool_id_hidden_from_http_and_offline_recovery(store):
    """Even a detached reservation cannot expose a pool entry via Docker fallback or public cleanup."""
    runtime = WorkspaceRuntime()
    app = create_test_app(runtime, store=store, warm_pool_size=1, agent_probe=PoolProbe(runtime),
                          reaper_enabled=False)
    async with app.router.lifespan_context(app):
        sid, txn = await wait_pool(store)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://control") as http:
            data = (await http.get("/v1/sandboxes")).json()["data"]
            assert data["items"] == [] and data["managed_count"] == 0
            routes = [("GET", ""), ("GET", "/readyz"), ("GET", "/pending-inspection"),
                      ("GET", "/endpoint"), ("GET", "/services/3000/endpoint"),
                      ("POST", "/pause"), ("POST", "/resume"), ("POST", "/renew"), ("DELETE", "")]
            for method, suffix in routes:
                kwargs = {"json": {"ttl_seconds": 60}} if suffix == "/renew" else {}
                response = await http.request(method, "/v1/sandboxes/" + sid + suffix, **kwargs)
                assert response.status_code == 404, (method, suffix, response.status_code)
            recovery = await app.state.service.recover_pending(sid)
            assert recovery.outcome == "skipped" and recovery.reason == "sandbox_not_found"
            assert not runtime.deletions and not runtime.transitions
            row = await store.get(sid)
            await store.delete(sid, txn, expected_version=row.version, release_reservation=False)
            assert await store.is_pool_owned(sid)
            for method, suffix in [("GET", ""), ("GET", "/endpoint"), ("DELETE", "")]:
                assert (await http.request(method, "/v1/sandboxes/" + sid + suffix)).status_code == 404
            assert runtime.deletions == []
    drain = SandboxService(runtime, store)
    async with running_pool(drain):
        async with asyncio.timeout(3):
            while await store.get_pool_entries():
                await asyncio.sleep(0.01)
        assert runtime.deletions == [(sid, True)] and ledger(store) == []


async def test_nonmatching_effective_options_use_cold_create(store):
    """Registered custom environments, explicit workspaces, nondefault resources and network all miss."""
    runtime = WorkspaceRuntime()
    svc = SandboxService(runtime, store, warm_pool_size=1, agent_probe=PoolProbe(runtime),
                         environment_names=("basic", "tools"))
    async with running_pool(svc):
        sid, txn = await wait_pool(store)
        workspace = await svc.create_workspace()
        for opts in (
            SandboxCreateOptions(environment="tools"),
            SandboxCreateOptions(resources=SandboxResources(memory_mib=512)),
            SandboxCreateOptions(network=SandboxNetwork(("example.org",))),
            SandboxCreateOptions(workspace_id=workspace.workspace_id),
        ):
            result = await svc.create(opts)
            assert result.sandbox_id != sid
            assert await store.get_pool_entries() == [(sid, txn, "ready")]
        assert len(runtime.specs) == 5


@pytest.mark.parametrize("cancelled", [True, False])
async def test_committed_claim_with_lost_response_is_replenished(store, monkeypatch, cancelled):
    """A cancelled caller or lost acknowledgement cannot strand the pool or deliver the same ID twice."""
    runtime = WorkspaceRuntime()
    service = SandboxService(runtime, store, warm_pool_size=1, agent_probe=PoolProbe(runtime))
    committed, resume = asyncio.Event(), asyncio.Event()
    original = store.claim_pool

    async def interrupted_claim(now, ttl_seconds):
        """Lose the response only after SQLite durably handed off ownership."""
        record = await original(now, ttl_seconds)
        committed.set()
        await resume.wait()
        if not cancelled:
            raise OSError("lost acknowledgement")
        return record

    async with running_pool(service):
        sid, txn = await wait_pool(store)
        monkeypatch.setattr(store, "claim_pool", interrupted_claim)
        request = asyncio.create_task(service.create())
        try:
            await asyncio.wait_for(committed.wait(), 3)
            if cancelled:
                request.cancel()
        finally:
            resume.set()
        with pytest.raises(asyncio.CancelledError if cancelled else errors.SandboxMetadataUnavailable):
            await request
        refill, _ = await wait_pool(store, exclude=sid)
        assert [row.sandbox_id for row in (await service.list_sandboxes()).items] == [sid]
        assert (await store.get(sid)).transaction_id == txn
        monkeypatch.setattr(store, "claim_pool", original)
        assert (await service.create()).sandbox_id == refill


@pytest.mark.parametrize("auth_enabled", [False, True])
async def test_restart_revalidates_and_drains_only_pool_members(store, auth_enabled):
    """Either size zero or disabled instance authentication drains exclusively unclaimed resources."""
    runtime = WorkspaceRuntime()
    first = SandboxService(runtime, store, warm_pool_size=1, agent_probe=PoolProbe(runtime))
    async with running_pool(first):
        sid, _ = await wait_pool(store)
        claim = await first.create()
        assert claim.sandbox_id == sid
        next_sid, _ = await wait_pool(store, exclude=sid)
    reopened = SQLiteLifecycleStore(store.database_path)
    await reopened.initialize()
    probe = PoolProbe(runtime)
    same_target = SandboxService(runtime, reopened, warm_pool_size=1, agent_probe=probe)
    async with running_pool(same_target):
        assert (await wait_pool(reopened))[0] == next_sid
        assert probe.calls >= 1
        assert (await same_target.get_endpoint(sid)).auth_required
    runtime.delete_error = errors.SandboxDeleteFailed(next_sid)
    runtime.delete_entered.clear()
    drain = SandboxService(runtime, reopened, warm_pool_size=0 if auth_enabled else 1,
                           instance_auth_enabled=auth_enabled, agent_probe=probe)
    async with running_pool(drain):
        await asyncio.wait_for(runtime.delete_entered.wait(), 3)
        assert (next_sid, True) in runtime.deletions and len(ledger(store)) == 2
        runtime.delete_error = None
        async with asyncio.timeout(8):
            while await reopened.get_pool_entries():
                await asyncio.sleep(0.02)
        assert list(runtime.instances) == [sid]
        assert [row[0] for row in ledger(store)] == [sid]
        assert (await drain.get(sid)).created_at == claim.created_at


@pytest.mark.parametrize("failure", ["stopped", "credential_rejected"])
async def test_restart_replaces_unhealthy_ready_member(store, monkeypatch, failure):
    """A stale ready marker cannot survive failed runtime or authenticated Agent verification."""
    from control_plane.services import warm_pool

    runtime = WorkspaceRuntime()
    probe = PoolProbe(runtime)
    first = SandboxService(runtime, store, warm_pool_size=1, agent_probe=probe)
    async with running_pool(first):
        old_id, old_txn = await wait_pool(store)
    runtime.delete = AsyncMock(wraps=runtime.delete)
    if failure == "stopped":
        runtime.statuses[old_id] = "stopped"
    else:
        old_token = runtime.instances[old_id].access_token
        original_check = probe.check_authenticated

        async def reject_old_credential(endpoint, token):
            """Simulate an ingress that no longer accepts the original stored secret."""
            if token == old_token:
                raise errors.SandboxAgentUnavailable()
            await original_check(endpoint, token)

        monkeypatch.setattr(probe, "check_authenticated", reject_old_credential)
        monkeypatch.setattr(warm_pool, "_READY_TIMEOUT", 0.01)
    reopened = SQLiteLifecycleStore(store.database_path)
    await reopened.initialize()
    restarted = SandboxService(runtime, reopened, warm_pool_size=1, agent_probe=probe)
    async with running_pool(restarted):
        replacement_id, replacement_txn = await wait_pool(reopened, exclude=old_id)
        runtime.delete.assert_awaited_once_with(old_id, expected_transaction_id=old_txn, delete_workspace=True)
        assert [row[:2] for row in ledger(store)] == [(replacement_id, replacement_txn)]
        assert (await restarted.create()).sandbox_id == replacement_id


async def test_cold_and_fill_compete_for_last_slot(tmp_path):
    """Independent connections race inside the same atomic admission transaction."""
    class RacingStore(SQLiteLifecycleStore):
        """Synchronize only the initial two pending writes."""

        def _create_sync(self, *args, **kwargs):
            """Enter both real prewrites before either worker can obtain the SQLite writer lock."""
            if not both_entered.is_set():
                gate.wait(timeout=4)
            return super()._create_sync(*args, **kwargs)

    both_entered = threading.Event()
    gate = threading.Barrier(2, action=both_entered.set)
    pool_store = RacingStore(tmp_path / "capacity.sqlite3")
    await pool_store.initialize()
    runtime = WorkspaceRuntime()
    pool = SandboxService(runtime, pool_store, warm_pool_size=1, max_instances=1, agent_probe=PoolProbe(runtime))
    cold = SandboxService(runtime, RacingStore(pool_store.database_path), max_instances=1)
    async with running_pool(pool):
        try:
            await cold.create()
        except errors.SandboxInstanceLimitExceeded:
            await wait_pool(pool_store)
        assert both_entered.is_set()
        assert len(runtime.specs) == 1 and len(ledger(pool_store)) == 1


async def test_idle_warm_pool_replaces_member_that_stops_after_publication(store, monkeypatch):
    """A stopped instance is withdrawn and replaced without a restart or any user request."""
    from control_plane.services import warm_pool

    monkeypatch.setattr(warm_pool, "_REFRESH_INTERVAL", 0.05)
    runtime = WorkspaceRuntime()
    svc = SandboxService(runtime, store, warm_pool_size=1, agent_probe=PoolProbe(runtime))
    async with running_pool(svc):
        original, _ = await wait_pool(store)
        runtime.statuses[original] = "stopped"
        replacement, _ = await wait_pool(store, exclude=original)
        assert runtime.deletions == [(original, True)]
        assert (await svc.create()).sandbox_id == replacement
