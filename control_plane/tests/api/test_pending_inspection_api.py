"""Exercise the single pending inspection through real routing and controlled adapters."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, call

import httpx
import pytest

from control_plane.domain.errors import DockerUnavailable
from control_plane.domain.maintenance import SandboxResourceInspection
from control_plane.domain.sandbox import SandboxLifecycleRecord
from control_plane.storage.base import LifecycleStoreError
from control_plane.tests.fakes import APIRuntime, FakeLifecycleStore, create_test_app


SANDBOX_ID = "sbx_" + "1" * 32
TRANSACTION_ID = "txn_" + "2" * 32
PATH = f"/v1/sandboxes/{SANDBOX_ID}/pending-inspection"
NOW = datetime(2026, 11, 23, 1, tzinfo=UTC)
RECORD = SandboxLifecycleRecord(SANDBOX_ID, TRANSACTION_ID, NOW, NOW + timedelta(minutes=30))
ROLES = ("container", "proxy", "network", "ingress", "workspace")


@pytest.mark.anyio
@pytest.mark.parametrize("classification,reason,found,missing", [
    ("all_present", "resources_present", ROLES, ()),
    ("partial", "resources_partial", ("network",), ("container", "proxy", "ingress", "workspace")),
    ("not_found", "resources_not_found", (), ROLES),
    ("conflict", "endpoint_auth_configuration_conflict", (), ()),
])
async def test_pending_inspection_exposes_only_the_observation(classification, reason, found, missing):
    """Return public role names and stable reason under the normal authenticated route."""
    store = FakeLifecycleStore()
    await store.create(RECORD)
    runtime = APIRuntime()
    runtime.inspect_resources = AsyncMock(return_value=SandboxResourceInspection(
        SANDBOX_ID, classification, reason, found, missing,
    ))
    app = create_test_app(runtime, store=store, auth_enabled=True, api_key="test-key")
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(PATH, headers={"Authorization": "Bearer test-key"})

    assert response.status_code == 200
    assert response.json() == {"code": 200, "message": "ok", "data": {
        "sandbox_id": SANDBOX_ID, "classification": classification, "reason": reason,
        "found_resources": list(found), "missing_resources": list(missing),
    }}
    assert TRANSACTION_ID not in response.text
    assert store.records == {SANDBOX_ID: RECORD}
    runtime.inspect_resources.assert_awaited_once_with(SANDBOX_ID, expected_transaction_id=TRANSACTION_ID)
    assert runtime.calls == 0


@pytest.mark.anyio
async def test_pending_inspection_does_not_publish_unknown_reasons_or_roles():
    """Keep unexpected adapter diagnostic strings out of an otherwise public observation."""
    store = FakeLifecycleStore()
    await store.create(RECORD)
    runtime = APIRuntime()
    runtime.inspect_resources = AsyncMock(return_value=SandboxResourceInspection(
        SANDBOX_ID, "partial", "private adapter detail", ("network", "private Docker ID"), ("container",),
    ))
    app = create_test_app(runtime, store=store)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(PATH)

    assert response.status_code == 200
    assert response.json() == {"code": 200, "message": "ok", "data": {
        "sandbox_id": SANDBOX_ID, "classification": "partial", "reason": "resources_partial",
        "found_resources": ["network"], "missing_resources": ["container"],
    }}


@pytest.mark.anyio
@pytest.mark.parametrize("initial,status,message", [
    (None, 404, "sandbox not found"),
    ("active", 409, "sandbox is not pending"),
    ("deleting", 409, "sandbox is not pending"),
])
async def test_pending_inspection_rejects_ineligible_records_before_runtime(initial, status, message):
    """A missing or non-pending record never starts Docker discovery."""
    store = FakeLifecycleStore()
    if initial is not None:
        store.records[SANDBOX_ID] = replace(RECORD, management_state=initial)
    runtime = APIRuntime()
    runtime.inspect_resources = AsyncMock()
    app = create_test_app(runtime, store=store)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(PATH)

    assert response.status_code == status
    assert response.json() == {"code": status, "message": message, "data": None}
    runtime.inspect_resources.assert_not_awaited()
    assert runtime.calls == 0


@pytest.mark.anyio
@pytest.mark.parametrize("final_record", [replace(RECORD, version=1), None])
async def test_pending_inspection_drops_roles_after_a_concurrent_change(final_record):
    """Discard even a partial inventory carrying both lists when the row changes or disappears."""
    store = FakeLifecycleStore()
    store.get = AsyncMock(side_effect=[RECORD, final_record])
    runtime = APIRuntime()
    runtime.inspect_resources = AsyncMock(return_value=SandboxResourceInspection(
        SANDBOX_ID, "partial", "resources_partial", ("network",), ("container",),
    ))
    app = create_test_app(runtime, store=store)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(PATH)

    assert response.status_code == 200
    assert response.json() == {"code": 200, "message": "ok", "data": {
        "sandbox_id": SANDBOX_ID, "classification": "changed", "reason": "pending_record_changed",
        "found_resources": [], "missing_resources": [],
    }}
    assert store.get.await_args_list == [call(SANDBOX_ID), call(SANDBOX_ID)]


@pytest.mark.anyio
@pytest.mark.parametrize("stage", ["initial", "reread", "docker", "unavailable_result", "runtime_failure"])
async def test_pending_inspection_outages_do_not_look_like_absence(stage):
    """Metadata and Runtime outages return fixed 503 envelopes without backend diagnostics."""
    store = FakeLifecycleStore()
    failure = LifecycleStoreError()
    if stage == "initial":
        store.get = AsyncMock(side_effect=failure)
    else:
        store.get = AsyncMock(side_effect=[RECORD, failure if stage == "reread" else RECORD])
    runtime = APIRuntime()
    runtime.inspect_resources = AsyncMock(return_value=SandboxResourceInspection(
        SANDBOX_ID, "unavailable", "private backend detail",
    ))
    if stage == "docker":
        runtime.inspect_resources.side_effect = DockerUnavailable("private backend detail")
    if stage == "runtime_failure":
        runtime.inspect_resources.side_effect = RuntimeError("private backend detail")
    app = create_test_app(runtime, store=store)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(PATH)

    metadata_failure = stage in {"initial", "reread"}
    assert response.status_code == 503
    assert response.json() == {
        "code": 503,
        "message": "sandbox lifecycle metadata is unavailable" if metadata_failure else "sandbox pending inspection is unavailable",
        "data": {"sandbox_id": SANDBOX_ID} if metadata_failure else None,
    }
    assert runtime.inspect_resources.await_count == (0 if stage == "initial" else 1)


@pytest.mark.anyio
@pytest.mark.parametrize("mode", ["timeout", "timeout-late-store-failure", "cancel"])
async def test_pending_inspection_settles_runtime_and_reread_before_timeout_or_cancel(mode):
    """A deadline or repeated request cancellation must leave the read worker to settle."""
    store = FakeLifecycleStore()
    final = LifecycleStoreError() if mode == "timeout-late-store-failure" else RECORD
    store.get = AsyncMock(side_effect=[RECORD, final])
    runtime = APIRuntime()
    entered, release = asyncio.Event(), asyncio.Event()

    async def inspect(sandbox_id, **kwargs):
        """Model a submitted runtime read whose worker must finish after HTTP cancellation."""
        entered.set()
        await release.wait()
        return SandboxResourceInspection(sandbox_id, "not_found", "resources_not_found")

    runtime.inspect_resources = AsyncMock(side_effect=inspect)
    app = create_test_app(runtime, store=store, sandbox_query_timeout=0.2 if mode != "cancel" else 5)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        request = asyncio.create_task(client.get(PATH))
        try:
            await asyncio.wait_for(entered.wait(), timeout=2)
            if mode == "cancel":
                request.cancel()
                await asyncio.sleep(0)
                request.cancel()
                await asyncio.sleep(0)
            else:
                async with asyncio.timeout(2):
                    while not request.cancelling():
                        await asyncio.sleep(0.01)
            assert not request.done()
            store.get.assert_awaited_once_with(SANDBOX_ID)
        finally:
            release.set()
            outcomes = await asyncio.gather(request, return_exceptions=True)

    assert store.get.await_args_list == [call(SANDBOX_ID), call(SANDBOX_ID)]
    if mode == "cancel":
        assert isinstance(outcomes[0], asyncio.CancelledError)
    else:
        response = outcomes[0]
        assert isinstance(response, httpx.Response)
        assert response.status_code == 504
        assert response.json() == {"code": 504, "message": "sandbox pending inspection timed out", "data": None}


@pytest.mark.anyio
async def test_unauthenticated_pending_inspection_never_enters_service():
    """When authentication is enabled, the new route is protected before any observation."""
    app = create_test_app(APIRuntime(), store=FakeLifecycleStore(), auth_enabled=True, api_key="test-key")
    app.state.service.inspect_pending = AsyncMock()
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        response = await client.get(PATH)

    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"
    assert response.json() == {"code": 401, "message": "authentication required", "data": None}
    app.state.service.inspect_pending.assert_not_awaited()
