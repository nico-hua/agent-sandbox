"""Assess proposed warm pool growth against a read-only snapshot of the v9 ledger."""

import sqlite3
from contextlib import closing
from dataclasses import replace

import pytest

from control_plane.domain.endpoint import SandboxAccessCredential
from control_plane.domain.resources import ResourceBudget, ResourceCost
from control_plane.storage.base import LifecycleInstanceLimitExceeded, LifecycleStoreError
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.storage.fakes import lifecycle

COST = ResourceCost(1500, 320, 96, 2)


async def create_member(store, index=1, *, max_instances=10):
    """Prepare an authenticated pool member through the actual pending prewrite."""
    item = replace(lifecycle(f"sbx_{index:032x}", f"txn_{index:032x}"), workspace_id=None)
    credential = SandboxAccessCredential(item.sandbox_id, item.transaction_id, "x" * 43)
    await store.create(item, pool_target=3, credential=credential, cost=COST, max_instances=max_instances)
    return item


@pytest.mark.anyio
@pytest.mark.parametrize(("dimension", "exact"), [
    ("cpu_millis", 6000), ("memory_mib", 1280), ("pids", 384), ("containers", 8),
])
async def test_headroom_prices_all_missing_members_without_writing(tmp_path, dimension, exact):
    """One preparing, one public and two missing members fit only at the exact budget."""
    path = tmp_path / "headroom.sqlite3"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    await create_member(store)
    await store.create(replace(lifecycle(), workspace_id=None), cost=COST)
    original = path.read_bytes()
    assert await store.pool_has_headroom(
        3, max_instances=4, cost=COST, budget=ResourceBudget(**{dimension: exact}),
    )
    assert not await store.pool_has_headroom(
        3, max_instances=4, cost=COST, budget=ResourceBudget(**{dimension: exact - 1}),
    )
    assert not await store.pool_has_headroom(3, max_instances=3, cost=COST, budget=ResourceBudget())
    assert path.read_bytes() == original


@pytest.mark.anyio
async def test_headroom_charges_cleaning_and_detached_pool_debts(tmp_path):
    """A cleanup obligation retains its slot and cost, and cannot fulfill the new target."""
    store = SQLiteLifecycleStore(tmp_path / "detached.sqlite3")
    await store.initialize()
    member = await create_member(store)
    identity = member.sandbox_id, member.transaction_id
    await store.set_pool_state(*identity, expected_state="preparing", state="cleaning")
    assert not await store.pool_has_headroom(1, max_instances=1, cost=COST, budget=ResourceBudget())
    await store.delete(*identity, expected_version=0, release_reservation=False)
    assert not await store.pool_has_headroom(1, max_instances=1, cost=COST, budget=ResourceBudget())
    assert not await store.pool_has_headroom(1, max_instances=2, cost=COST, budget=ResourceBudget(containers=3))
    await store.settle_creation(*identity, cleaned=True)
    assert await store.pool_has_headroom(1, max_instances=1, cost=COST, budget=ResourceBudget(containers=2))


@pytest.mark.anyio
async def test_headroom_requires_a_complete_known_ledger_even_with_unlimited_budgets(tmp_path):
    """Unknown costs and missing reservations cannot authorize adaptive growth."""
    path = tmp_path / "unknown.sqlite3"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    await store.create(replace(lifecycle(), workspace_id=None))
    assert await store.pool_has_headroom(1, max_instances=10, cost=COST, budget=ResourceBudget()) is None
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DELETE FROM resource_reservations")
    with pytest.raises(LifecycleStoreError):
        await store.pool_has_headroom(1, max_instances=10, cost=COST, budget=ResourceBudget())


@pytest.mark.anyio
async def test_headroom_does_not_reserve_a_slot_against_a_competing_create(tmp_path):
    """A later pending prewrite rechecks the real limit after a positive growth assessment."""
    path = tmp_path / "race.sqlite3"
    store, peer = SQLiteLifecycleStore(path), SQLiteLifecycleStore(path)
    await store.initialize()
    assert await store.pool_has_headroom(1, max_instances=1, cost=COST, budget=ResourceBudget())
    await peer.create(replace(lifecycle(), workspace_id=None), cost=COST, max_instances=1)
    with pytest.raises(LifecycleInstanceLimitExceeded):
        await create_member(store, max_instances=1)
    assert await store.get_pool_entries() == []


@pytest.mark.anyio
async def test_headroom_fails_closed_on_invalid_pool_state(tmp_path):
    """An inconsistent pool entry prevents an estimate even if the cost ledger is intact."""
    path = tmp_path / "invalid.sqlite3"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    await create_member(store)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA ignore_check_constraints = ON")
        db.execute("UPDATE warm_pool_entries SET state = 'unrecognized'")
    with pytest.raises(LifecycleStoreError):
        await store.pool_has_headroom(2, max_instances=10, cost=COST, budget=ResourceBudget())
