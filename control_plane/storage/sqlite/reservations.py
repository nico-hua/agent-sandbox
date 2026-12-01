"""Resource reservation operations within caller-owned SQLite transactions."""

import sqlite3

from control_plane.domain.resources import ResourceBudget, ResourceCost
from control_plane.domain.sandbox import SandboxLifecycleRecord
from control_plane.storage.base import (
    LifecycleInstanceLimitExceeded,
    LifecycleResourceBudgetExceeded,
    LifecycleStoreConflict,
)
from control_plane.storage.sqlite.schema import check_reservations


def reserve_capacity(
    connection: sqlite3.Connection, record: SandboxLifecycleRecord, max_instances: int,
    cost: ResourceCost | None, budget: ResourceBudget,
) -> None:
    """Check both capacity limits and claim the original transaction under BEGIN IMMEDIATE."""
    check_reservations(connection)
    # A detached pool-owned reservation still occupies a managed instance slot.
    count = connection.execute(
        "SELECT (SELECT COUNT(*) FROM lifecycle_records) + COUNT(*) FROM warm_pool_entries p "
        "WHERE NOT EXISTS (SELECT 1 FROM lifecycle_records l "
        "WHERE l.sandbox_id = p.sandbox_id AND l.transaction_id = p.transaction_id)"
    ).fetchone()[0]
    if count >= max_instances:
        raise LifecycleInstanceLimitExceeded()
    identity = (record.sandbox_id, record.transaction_id)
    if connection.execute(
        "SELECT 1 FROM resource_reservations WHERE sandbox_id = ? AND transaction_id = ?", identity,
    ).fetchone() is not None:
        raise LifecycleStoreConflict("already_exists")
    if connection.execute("SELECT 1 FROM warm_pool_entries WHERE sandbox_id = ?", (record.sandbox_id,)).fetchone():
        raise LifecycleStoreConflict("already_exists")
    if budget.enabled:
        totals = connection.execute(
            "SELECT COUNT(*) - COUNT(cpu_millis) AS unknown, SUM(cpu_millis) AS cpu_millis, "
            "SUM(memory_mib) AS memory_mib, SUM(pids) AS pids, SUM(containers) AS containers "
            "FROM resource_reservations"
        ).fetchone()
        if cost is None or totals["unknown"]:
            raise LifecycleResourceBudgetExceeded()
        for dimension, limit in vars(budget).items():
            if limit is not None and (totals[dimension] or 0) + getattr(cost, dimension) > limit:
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
