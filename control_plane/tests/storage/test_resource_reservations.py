"""Verify version checks and transaction-guarded resource reservations in real SQLite."""

import sqlite3
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import pytest

from control_plane.domain.resources import ResourceBudget, ResourceCost
from control_plane.storage.base import LifecycleResourceBudgetExceeded, LifecycleSchemaError, LifecycleStoreError
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.storage.fakes import TOKEN, WORKSPACE_ID, lifecycle, workspace


@pytest.mark.anyio
async def test_schema_7_is_rejected_without_modifying_the_database(tmp_path):
    """Reject a complete v7 database, preserving its instance, workspace and credential."""
    path = tmp_path / "legacy.sqlite3"
    item = lifecycle()
    volume = workspace()
    with closing(sqlite3.connect(path)) as connection, connection:
        fixture = Path(__file__).parent / "fixtures" / "schema_7.sql"
        connection.executescript(fixture.read_text(encoding="utf-8"))
        connection.execute(
            "INSERT INTO workspaces VALUES (?, ?, ?, ?, 1, 2, 'available')",
            (WORKSPACE_ID, TOKEN, volume.volume_name, volume.image_id),
        )
        connection.execute(
            "INSERT INTO lifecycle_records VALUES (?, ?, 1, 2, 1, 'active', ?)",
            (item.sandbox_id, item.transaction_id, WORKSPACE_ID),
        )
        connection.execute(
            "INSERT INTO endpoint_credentials VALUES (?, ?, ?)",
            (item.sandbox_id, item.transaction_id, "z" * 43),
        )
    original = path.read_bytes()
    with pytest.raises(LifecycleSchemaError):
        await SQLiteLifecycleStore(path).initialize()
    assert path.read_bytes() == original


@pytest.mark.anyio
async def test_deletion_started_during_creation_needs_fresh_exact_cleanup(tmp_path):
    """An earlier empty Docker inspection cannot release a subsequently settled creator."""
    path = tmp_path / "db"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    item = replace(lifecycle(), workspace_id=None)
    key = item.sandbox_id, item.transaction_id
    cost = ResourceCost(1500, 320, 96, 2)
    budget = ResourceBudget(containers=2)
    await store.create(item, cost=cost, budget=budget)
    assert await store.creation_in_progress(*key)
    await store.settle_creation(*key, cleaned=False)
    await store.delete(*key, expected_version=0, release_reservation=False)
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    assert await store.get_orphan_reservations(item.sandbox_id) == [(item.transaction_id, False)]
    newcomer = replace(item, transaction_id="new")
    with pytest.raises(LifecycleResourceBudgetExceeded):
        await store.create(newcomer, cost=cost, budget=budget)
    await store.settle_creation(*key, cleaned=True)
    await store.create(newcomer, cost=cost, budget=budget)
    await store.settle_creation(*key, cleaned=True)
    assert await store.creation_in_progress(item.sandbox_id, "new")


@pytest.mark.anyio
async def test_missing_reservation_is_storage_error_even_at_limit(tmp_path):
    """Broken ledger coverage cannot masquerade as a full or available budget."""
    path = tmp_path / "db"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    item = replace(lifecycle(), workspace_id=None)
    await store.create(item)
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DELETE FROM resource_reservations")
    with pytest.raises(LifecycleStoreError) as failure:
        await store.create(replace(item, sandbox_id="new"), max_instances=1,
                           budget=ResourceBudget(containers=2), cost=ResourceCost(1, 1, 1, 1))
    assert type(failure.value) is LifecycleStoreError


@pytest.mark.anyio
async def test_confirmed_cleanup_before_metadata_removal_releases_once(tmp_path):
    """Late creator cleanup still counts if a competing deleter took an early snapshot."""
    path = tmp_path / "db"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    item = replace(lifecycle(), workspace_id=None)
    key = item.sandbox_id, item.transaction_id
    cost = ResourceCost(1500, 320, 96, 2)
    budget = ResourceBudget(containers=2)
    await store.create(item, cost=cost, budget=budget)
    peer = SQLiteLifecycleStore(path)
    assert await peer.creation_in_progress(*key)
    await store.settle_creation(*key, cleaned=True)
    await store.settle_creation(*key, cleaned=False)
    await peer.delete(*key, expected_version=0, release_reservation=False)
    assert await store.get_orphan_reservations(item.sandbox_id) == []
    await store.create(replace(item, transaction_id="next"), cost=cost, budget=budget)


@pytest.mark.anyio
@pytest.mark.parametrize("alteration", [
    "memory_mib = NULL", "cpu_millis = -1", "creating = 2", "cleanup_confirmed = 1",
])
async def test_corrupted_reservation_fails_initialization_and_admission(tmp_path, alteration):
    """Persisted CHECK violations must be detected before capacity comparisons."""
    path = tmp_path / "db"
    store = SQLiteLifecycleStore(path)
    await store.initialize()
    item = replace(lifecycle(), workspace_id=None)
    cost = ResourceCost(1500, 320, 96, 2)
    await store.create(item, cost=cost)
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("PRAGMA ignore_check_constraints = ON")
        connection.execute(f"UPDATE resource_reservations SET {alteration}")
    with pytest.raises(LifecycleStoreError) as startup_failure:
        await SQLiteLifecycleStore(path).initialize()
    assert type(startup_failure.value) is LifecycleStoreError
    with pytest.raises(LifecycleStoreError) as admission_failure:
        await store.create(replace(item, sandbox_id="second"), max_instances=1,
                           cost=cost, budget=ResourceBudget(containers=2))
    assert type(admission_failure.value) is LifecycleStoreError
