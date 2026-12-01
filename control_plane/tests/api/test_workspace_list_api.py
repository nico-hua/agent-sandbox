"""Workspace collection requests exercise real metadata and the admin HTTP boundary."""

import asyncio
from dataclasses import replace
from unittest.mock import Mock

import httpx
import pytest

from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import create_test_app
from control_plane.tests.http_assertions import assert_failure, success_data
from control_plane.tests.storage.fakes import binding, lifecycle, workspace


def list_client(runtime, store, **options):
    """Exercise the real admin router and Service with the supplied persistence boundary."""
    app = create_test_app(
        runtime, store=store, reaper_enabled=False, auth_enabled=True, api_key="list-admin", **options,
    )
    return httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://control",
        headers={"Authorization": "Bearer list-admin"},
    )


@pytest.mark.anyio
async def test_workspace_list_returns_only_persisted_public_facts(tmp_path):
    """Follow a default page through tied creation times, including the exclusive holder."""
    runtime = Mock()
    store = SQLiteLifecycleStore(tmp_path / "list.sqlite3")
    await store.initialize()
    held = workspace()
    async with list_client(runtime, store) as client:
        assert success_data(await client.get("/v1/workspaces")) == {"items": [], "next_cursor": None}
        await store.create_workspace(held)
        await store.confirm_workspace(held.workspace_id, held.creation_token, expected_version=0)
        record = lifecycle()
        await store.create_with_workspace(record, binding(record), expected_workspace_version=1)
        for index in range(20):
            workspace_id = f"wsp_{index:032x}"
            row = replace(held, workspace_id=workspace_id, volume_name="agent-sandbox-" + workspace_id,
                          creation_token=f"wct_{index:032x}")
            await store.create_workspace(row)
        response = await client.get("/v1/workspaces")
        assert response.headers["Cache-Control"] == "no-store"
        page = success_data(response)
        assert set(page) == {"items", "next_cursor"}
        assert len(page["items"]) == 20
        assert [item["workspace_id"] for item in page["items"]] == [f"wsp_{i:032x}" for i in range(20)]
        assert page["items"][0] == {
            "workspace_id": "wsp_" + "0" * 32, "status": "pending", "sandbox_id": None,
            "created_at": "2026-11-03T00:00:00Z",
        }
        assert page["next_cursor"]
        following = await client.get("/v1/workspaces", params={"cursor": page["next_cursor"], "limit": 1})
        assert success_data(following) == {
            "items": [{"workspace_id": held.workspace_id, "status": "occupied", "sandbox_id": record.sandbox_id,
                       "created_at": "2026-11-03T00:00:00Z"}],
            "next_cursor": None,
        }
    assert not runtime.mock_calls


@pytest.mark.anyio
@pytest.mark.parametrize("query", [
    "limit=0", "limit=101", "limit=-1", "limit=1.0", "limit=", "limit=1&limit=2",
    "cursor=a&cursor=b", "other=value", "cursor=", "cursor=v1.@@",
])
async def test_workspace_list_rejects_invalid_parameters_before_storage(query):
    """Reject ambiguous parameters and malformed cursor positions before any backend I/O."""
    runtime, store = Mock(), Mock()
    async with list_client(runtime, store) as client:
        response = await client.get("/v1/workspaces?" + query)
    assert response.status_code == 400 and response.headers["Cache-Control"] == "no-store"
    assert_failure(response, "invalid workspace list parameters")
    assert not runtime.mock_calls and not store.mock_calls


@pytest.mark.anyio
async def test_workspace_list_authenticates_before_query_validation():
    """A missing or incorrect admin key cannot reveal query validation or page data."""
    runtime, store = Mock(), Mock()
    async with list_client(runtime, store) as client:
        del client.headers["Authorization"]
        for headers in ({}, {"Authorization": "Bearer incorrect"}):
            response = await client.get("/v1/workspaces?limit=invalid", headers=headers)
            assert response.status_code == 401 and response.headers["Cache-Control"] == "no-store"
            assert response.headers["WWW-Authenticate"] == "Bearer"
            assert_failure(response, "authentication required")
    assert not runtime.mock_calls and not store.mock_calls


@pytest.mark.anyio
@pytest.mark.parametrize(("delay", "status", "message"), [
    (False, 503, "workspace list is unavailable"), (True, 504, "workspace list query timed out"),
])
async def test_workspace_list_sanitizes_storage_failures_and_deadlines(delay, status, message):
    """Metadata errors, including one arising during deadline cancellation, have stable responses."""
    runtime, store = Mock(), Mock()

    async def fail_read(*, limit, cursor):
        """Raise a private adapter error immediately or while unwinding the expired read."""
        if delay:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                pass
        raise ValueError("private metadata detail")

    store.list_workspaces = fail_read
    async with list_client(runtime, store, sandbox_query_timeout=0.01) as client:
        response = await client.get("/v1/workspaces")
    assert response.status_code == status and response.headers["Cache-Control"] == "no-store"
    assert_failure(response, message)
    assert not runtime.mock_calls
