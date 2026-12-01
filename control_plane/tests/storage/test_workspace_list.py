"""Verify bounded public workspace pages against temporary schema-v8 databases."""

import base64
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import asdict, replace
from datetime import timedelta

import pytest

from control_plane.storage.base import LifecycleStoreError
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.storage.fakes import NOW, binding, lifecycle, workspace


def workspace_at(index, created_at=NOW):
    """Give each test workspace distinct ownership fields and a chosen ordering time."""
    workspace_id = f"wsp_{index:032x}"
    return replace(workspace(), workspace_id=workspace_id, creation_token=f"wct_{index:032x}",
                   volume_name=f"agent-sandbox-{workspace_id}", created_at=created_at)


@pytest.mark.anyio
async def test_workspace_list_joins_public_metadata_in_one_bounded_read(tmp_path, monkeypatch):
    """The four public states include authoritative holders and exclude private columns."""
    store = SQLiteLifecycleStore(tmp_path / "list.sqlite3")
    await store.initialize()
    held = workspace()
    pending, free, deleting = [workspace_at(i) for i in (1, 2, 3)]
    for row in (held, deleting, free, pending):
        await store.create_workspace(row)
    for row in (held, free, deleting):
        await store.confirm_workspace(row.workspace_id, row.creation_token, expected_version=0)
    await store.claim_workspace_deletion(deleting.workspace_id, deleting.creation_token, expected_version=1)
    holder = lifecycle()
    await store.create_with_workspace(holder, binding(holder), expected_workspace_version=1)
    await store.mark_deleting(holder.sandbox_id, holder.transaction_id, expected_version=0)
    await store.create(replace(lifecycle("other", "other"), workspace_id=None))
    original_connection = store._connection
    statements = []

    @contextmanager
    def public_connection():
        """Reject reads of any identity beyond the columns needed for a public page."""
        allowed = {
            ("workspaces", "workspace_id"), ("workspaces", "management_state"),
            ("workspaces", "created_at_us"), ("lifecycle_records", "workspace_id"),
            ("lifecycle_records", "sandbox_id"),
        }

        def authorize(action, table, column, database, source):
            """Let SQLite enforce the column boundary even for SELECT * or unused joins."""
            if action == sqlite3.SQLITE_READ and (table, column) not in allowed:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        with original_connection() as connection:
            connection.set_authorizer(authorize)
            connection.set_trace_callback(statements.append)
            yield connection

    monkeypatch.setattr(store, "_connection", public_connection)
    page = await store.list_workspaces(limit=4)
    assert [asdict(row) for row in page.items] == [
        {"workspace_id": row.workspace_id, "status": status, "sandbox_id": sandbox_id, "created_at": NOW}
        for row, status, sandbox_id in (
            (pending, "pending", None), (free, "available", None),
            (deleting, "deleting", None), (held, "occupied", holder.sandbox_id),
        )
    ]
    assert page.next_cursor is None
    selects = [statement.upper() for statement in statements if statement.lstrip().upper().startswith("SELECT")]
    assert len(selects) == 1 and "LIMIT 5" in selects[0]


@pytest.mark.anyio
async def test_workspace_pages_use_microsecond_keyset_after_deleted_anchor(tmp_path):
    """A boundary ID can disappear between page reads without skipping tied successors."""
    store = SQLiteLifecycleStore(tmp_path / "list.sqlite3")
    await store.initialize()
    empty = await store.list_workspaces()
    assert empty.items == () and empty.next_cursor is None
    later = workspace_at(0, NOW + timedelta(microseconds=1))
    first, anchor, third = [workspace_at(i) for i in (1, 2, 3)]
    for row in (later, third, anchor, first):
        await store.create_workspace(row)
    page = await store.list_workspaces(limit=2)
    assert [row.workspace_id for row in page.items] == [first.workspace_id, anchor.workspace_id]
    encoded = base64.urlsafe_b64encode(f'[1793664000000000,"{anchor.workspace_id}"]'.encode()).decode().rstrip("=")
    assert page.next_cursor == "v1." + encoded
    await store.confirm_workspace(anchor.workspace_id, anchor.creation_token, expected_version=0)
    await store.claim_workspace_deletion(anchor.workspace_id, anchor.creation_token, expected_version=1)
    await store.delete_workspace(anchor.workspace_id, anchor.creation_token, expected_version=2)
    last = await store.list_workspaces(limit=2, cursor=page.next_cursor)
    assert [row.workspace_id for row in last.items] == [third.workspace_id, later.workspace_id]
    assert last.items[-1].created_at == later.created_at
    assert last.next_cursor is None


@pytest.mark.anyio
@pytest.mark.parametrize("query", [
    {"limit": True}, {"limit": 0}, {"limit": 101}, {"limit": 1.0},
    {"cursor": ""}, {"cursor": "v2.abc"}, {"cursor": "v1." + "a" * 254},
    {"cursor": "v1." + base64.urlsafe_b64encode(
        b'[0,"sbx_00000000000000000000000000000000"]').decode().rstrip("=")},
    {"cursor": "v1." + base64.urlsafe_b64encode(
        b'[0, "wsp_00000000000000000000000000000000"]').decode().rstrip("=")},
])
async def test_workspace_list_rejects_invalid_query_before_io(tmp_path, query):
    """A sandbox cursor and a noncanonical workspace cursor cannot enter storage."""
    store = SQLiteLifecycleStore(tmp_path / "absent.sqlite3")
    with pytest.raises(ValueError):
        await store.list_workspaces(**query)
    assert not store.database_path.exists()


@pytest.mark.anyio
async def test_workspace_list_reports_invalid_persisted_creation_time(tmp_path):
    """An out-of-range SQLite date is a storage failure even on a read-only list."""
    store = SQLiteLifecycleStore(tmp_path / "list.sqlite3")
    await store.initialize()
    row = workspace()
    with closing(sqlite3.connect(store.database_path)) as connection, connection:
        connection.execute("INSERT INTO workspaces VALUES (?, ?, ?, ?, ?, 0, 'pending')", (
            row.workspace_id, row.creation_token, row.volume_name, row.image_id, 2**63 - 1,
        ))
    with pytest.raises(LifecycleStoreError):
        await store.list_workspaces()
