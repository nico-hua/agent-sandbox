"""Resource reservation operations within caller-owned SQLite transactions."""

import sqlite3

from control_plane.domain.resources import ResourceBudget, ResourceCost
from control_plane.domain.sandbox import SandboxLifecycleRecord
from control_plane.storage.base import (
    LifecycleInstanceLimitExceeded,
    LifecycleResourceBudgetExceeded,
    LifecycleStoreConflict,
    LifecycleStoreError,
)
from control_plane.storage.sqlite.schema import check_reservations


def _occupied_slots(connection: sqlite3.Connection) -> int:
    """Count managed instances and detached pool obligations still charged a slot."""
    return connection.execute(
        "SELECT (SELECT COUNT(*) FROM lifecycle_records) + COUNT(*) FROM warm_pool_entries p "
        "WHERE NOT EXISTS (SELECT 1 FROM lifecycle_records l "
        "WHERE l.sandbox_id = p.sandbox_id AND l.transaction_id = p.transaction_id)"
    ).fetchone()[0]


def _fits_budget(
    connection: sqlite3.Connection, cost: ResourceCost | None, budget: ResourceBudget, additional: int,
) -> bool | None:
    """Price additional instances only when all outstanding reservation costs are known."""
    totals = connection.execute(
        "SELECT COUNT(*) - COUNT(cpu_millis) AS unknown, SUM(cpu_millis) AS cpu_millis, "
        "SUM(memory_mib) AS memory_mib, SUM(pids) AS pids, SUM(containers) AS containers "
        "FROM resource_reservations"
    ).fetchone()
    if cost is None or totals["unknown"]:
        return None
    return all(
        limit is None or (totals[dimension] or 0) + additional * getattr(cost, dimension) <= limit
        for dimension, limit in vars(budget).items()
    )


def pool_has_headroom(
    connection: sqlite3.Connection, proposed_target: int, max_instances: int,
    cost: ResourceCost, budget: ResourceBudget,
) -> bool | None:
    """Check the full proposed target within the caller's read transaction."""
    check_reservations(connection)
    if connection.execute("PRAGMA quick_check(warm_pool_entries)").fetchone()[0] != "ok":
        raise LifecycleStoreError()
    # Cleaning and detached entries remain charged but cannot satisfy demand.
    members = connection.execute(
        "SELECT COUNT(*) FROM warm_pool_entries p JOIN lifecycle_records l "
        "ON l.sandbox_id = p.sandbox_id AND l.transaction_id = p.transaction_id "
        "WHERE p.state IN ('preparing', 'ready') AND l.management_state IN ('pending', 'active')"
    ).fetchone()[0]
    missing = max(0, proposed_target - members)
    return (
        _occupied_slots(connection) + missing <= max_instances
        and _fits_budget(connection, cost, budget, missing)
    )


def reserve_capacity(
    connection: sqlite3.Connection, record: SandboxLifecycleRecord, max_instances: int,
    cost: ResourceCost | None, budget: ResourceBudget,
) -> None:
    """Check both capacity limits and claim the original transaction under BEGIN IMMEDIATE."""
    check_reservations(connection)
    if _occupied_slots(connection) >= max_instances:
        raise LifecycleInstanceLimitExceeded()
    identity = (record.sandbox_id, record.transaction_id)
    if connection.execute(
        "SELECT 1 FROM resource_reservations WHERE sandbox_id = ? AND transaction_id = ?", identity,
    ).fetchone() is not None:
        raise LifecycleStoreConflict("already_exists")
    if connection.execute("SELECT 1 FROM warm_pool_entries WHERE sandbox_id = ?", (record.sandbox_id,)).fetchone():
        raise LifecycleStoreConflict("already_exists")
    if budget.enabled and not _fits_budget(connection, cost, budget, 1):
        raise LifecycleResourceBudgetExceeded()
    values = (None, None, None, None) if cost is None else (
        cost.cpu_millis, cost.memory_mib, cost.pids, cost.containers,
    )
    connection.execute(
        "INSERT INTO resource_reservations "
        "(sandbox_id, transaction_id, cpu_millis, memory_mib, pids, containers, creating) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)", (*identity, *values, int(cost is not None)),
    )


def settle_reservation(
    connection: sqlite3.Connection, sandbox_id: str, transaction_id: str, *, cleaned: bool,
) -> None:
    """Finish the original creator, removing a detached reservation only with cleanup evidence."""
    identity = sandbox_id, transaction_id
    if cleaned:
        connection.execute(
            "DELETE FROM resource_reservations WHERE sandbox_id = ? AND transaction_id = ? "
            "AND NOT EXISTS (SELECT 1 FROM lifecycle_records WHERE sandbox_id = ? AND transaction_id = ?)",
            (*identity, *identity),
        )
    connection.execute(
        "UPDATE resource_reservations SET creating = 0, cleanup_confirmed = MAX(cleanup_confirmed, ?) "
        "WHERE sandbox_id = ? AND transaction_id = ?", (int(cleaned), *identity),
    )
