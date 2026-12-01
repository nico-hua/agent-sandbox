"""SQLite ownership and reservation boundaries for private warm-pool instances."""

import asyncio
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest

from control_plane.domain.endpoint import SandboxAccessCredential
from control_plane.domain.resources import ResourceBudget, ResourceCost
from control_plane.storage.base import LifecycleInstanceLimitExceeded, LifecycleSchemaError, LifecycleStoreConflict
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.storage.fakes import NOW, lifecycle

COST = ResourceCost(1500, 320, 96, 2)


async def prepare(store, index=1, max_instances=2):
    """Prewrite a pool-owned authenticated instance with a real reservation."""
    item = replace(lifecycle(f"sbx_{index:032x}", f"txn_{index:032x}"), workspace_id=None)
    credential = SandboxAccessCredential(item.sandbox_id, item.transaction_id, "x" * 43)
    await store.create(item, pool_target=2, credential=credential, cost=COST,
                       budget=ResourceBudget(containers=4), max_instances=max_instances)
    return item


@pytest.mark.anyio
async def test_warm_pool_atomic_handoff_and_visible_lease(tmp_path):
    """A private row appears once with a lease starting at the successful handoff."""
    path = tmp_path / "pool.sqlite3"
    store, peer = SQLiteLifecycleStore(path), SQLiteLifecycleStore(path)
    await store.initialize()
    item = await prepare(store)
    key = item.sandbox_id, item.transaction_id
    now = NOW + timedelta(days=3)
    assert await store.list_pending() == []
    assert not await store.set_pool_state(*key, expected_state="preparing", state="ready")
    await store.activate(*key, expected_version=0)
    assert await store.set_pool_state(*key, expected_state="preparing", state="ready")
    assert (await store.list_sandboxes()).managed_count == 0
    assert await store.list_reap_candidates(now) == []
    assert await store.claim_expired(*key, expected_version=1, now=now) is None
    assert await store.is_pool_owned(item.sandbox_id)
    await peer.reset_pool_ready()
    assert await store.claim_pool(now, 17) is None
    assert await peer.set_pool_state(*key, expected_state="preparing", state="ready")
    results = await asyncio.gather(store.claim_pool(now, 17), peer.claim_pool(now, 17))
    claimed, = [result for result in results if result is not None]
    assert claimed.created_at == item.created_at and claimed.claimed_at == now
    assert claimed.expires_at == now + timedelta(seconds=17)
    assert await store.get(item.sandbox_id) == claimed
    assert (await store.get_credential(*key)).access_token == "x" * 43
    assert not await store.is_pool_owned(item.sandbox_id)
    page = await store.list_sandboxes()
    assert page.managed_count == 1 and page.items[0].created_at == now
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT COUNT(*), SUM(containers) FROM resource_reservations").fetchone() == (1, 2)


@pytest.mark.anyio
async def test_warm_pool_detached_cleanup_retains_slot_and_ownership(tmp_path):
    """Detaching a creator's metadata preserves its pool marker, slot and budget."""
    store = SQLiteLifecycleStore(tmp_path / "pool.sqlite3")
    await store.initialize()
    item = await prepare(store, max_instances=1)
    key = item.sandbox_id, item.transaction_id
    await store.delete(*key, expected_version=0, release_reservation=False)
    assert await store.is_pool_owned(item.sandbox_id)
    with pytest.raises(LifecycleInstanceLimitExceeded):
        await prepare(store, index=2, max_instances=1)
    await store.settle_creation(*key, cleaned=True)
    assert await store.get_pool_entries() == []
    await prepare(store, index=2, max_instances=1)


@pytest.mark.anyio
async def test_warm_pool_schema_rejects_existing_v8(tmp_path):
    """A database with the previous version remains byte-identical after rejection."""
    db = tmp_path / "v8.sqlite3"
    with closing(sqlite3.connect(db)) as connection, connection:
        connection.executescript((Path(__file__).parent / "fixtures/schema_8.sql").read_text())
        connection.execute("INSERT INTO lifecycle_records VALUES ('old', 'txn', 1, 2, 1, 'active', NULL)")
        connection.execute("INSERT INTO resource_reservations VALUES ('old', 'txn', 1500, 320, 96, 2, 0, 0)")
    original = db.read_bytes()
    with pytest.raises(LifecycleSchemaError):
        await SQLiteLifecycleStore(db).initialize()
    assert db.read_bytes() == original


@pytest.mark.anyio
async def test_warm_pool_fillers_serialize_preparation_below_target(tmp_path):
    """Independent writers cannot prepare two entries at once even when the target is two."""
    path = tmp_path / "two.sqlite3"
    first, second = SQLiteLifecycleStore(path), SQLiteLifecycleStore(path)
    await first.initialize()
    results = await asyncio.gather(prepare(first), prepare(second, index=2), return_exceptions=True)
    winner, = [item for item in results if not isinstance(item, BaseException)]
    failure, = [item for item in results if isinstance(item, BaseException)]
    assert isinstance(failure, LifecycleStoreConflict) and failure.reason == "state_conflict"
    key = winner.sandbox_id, winner.transaction_id
    await first.activate(*key, expected_version=0)
    assert await second.set_pool_state(*key, expected_state="preparing", state="ready")
    await prepare(second, index=3)
    assert len(await first.get_pool_entries()) == 2


@pytest.mark.anyio
async def test_warm_pool_page_cursor_orders_by_user_lease(tmp_path):
    """A pool instance created first sorts after a cold user instance when claimed later."""
    store = SQLiteLifecycleStore(tmp_path / "paging.sqlite3")
    await store.initialize()
    pooled = await prepare(store)
    key = pooled.sandbox_id, pooled.transaction_id
    await store.activate(*key, expected_version=0)
    assert await store.set_pool_state(*key, expected_state="preparing", state="ready")
    cold = replace(pooled, sandbox_id="sbx_" + "f" * 32, transaction_id="cold",
                   created_at=NOW + timedelta(seconds=5))
    await store.create(cold, cost=COST)
    claimed = await store.claim_pool(lambda: NOW + timedelta(seconds=10), 11)
    first = await store.list_sandboxes(limit=1)
    second = await store.list_sandboxes(limit=1, cursor=first.next_cursor)
    assert first.managed_count == second.managed_count == 2
    assert [item.sandbox_id for item in first.items + second.items] == [cold.sandbox_id, pooled.sandbox_id]
    assert second.items[0].created_at == claimed.claimed_at
    assert second.next_cursor is None


@pytest.mark.anyio
async def test_warm_pool_stale_verification_and_future_physical_time_cannot_be_claimed(tmp_path, monkeypatch):
    """Skip a stale proof or a backwards lease clock without consuming the original allocation."""
    from control_plane.storage.sqlite import sqlite_store

    store = SQLiteLifecycleStore(tmp_path / "freshness.sqlite3")
    await store.initialize()
    item = await prepare(store)
    key = item.sandbox_id, item.transaction_id
    await store.activate(*key, expected_version=0)
    clock_ns = 200_000_000_000
    monkeypatch.setattr(sqlite_store, "time_ns", lambda: clock_ns)
    assert await store.set_pool_state(*key, expected_state="preparing", state="ready")
    assert await store.claim_pool(item.created_at - timedelta(seconds=1), 3) is None
    clock_ns += 61_000_000_000
    assert await store.claim_pool(item.created_at, 3) is None
    assert await store.is_pool_owned(item.sandbox_id)
    await store.reset_pool_ready()
    assert await store.set_pool_state(*key, expected_state="preparing", state="ready")
    assert (await store.claim_pool(item.created_at, 3)).sandbox_id == item.sandbox_id
