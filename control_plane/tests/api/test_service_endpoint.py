"""Controlled service connection delivery, strict ports and Docker capability evidence."""

import asyncio
from dataclasses import FrozenInstanceError, replace
from unittest.mock import Mock

import httpx
import pytest

from control_plane.tests.fakes import create_test_app
from control_plane.domain.errors import SandboxEndpointUnavailable, SandboxImageUnavailable
from control_plane.services.sandbox_service import SandboxService
from control_plane.runtime.docker.docker_runtime import DockerRuntime
from control_plane.tests.http_assertions import assert_failure, failure_body, success_data
from control_plane.tests.fakes import FakeLifecycleStore
from control_plane.tests.fakes import (
    ADMIN,
    CredentialRuntime,
)
from control_plane.tests.runtime.fakes import authenticated_client
from control_plane.tests.runtime.fakes import ENDPOINT_SPEC as SPEC
from control_plane.tests.runtime.fakes import (
    RecordingClient,
    make_spec,
)

SERVICES_LABEL = "io.agent-sandbox.endpoint-services-version"
IMAGE_LABEL = "io.agent-sandbox.proxy-services-version"


class ServicesRuntime(CredentialRuntime):
    """Provide verified service capability alongside the existing authenticated entry."""

    async def get_endpoint(self, sandbox_id):
        """Report capability independently of Service's credential and identity checks."""
        return replace(await super().get_endpoint(sandbox_id), services_version="1")


@pytest.mark.anyio
@pytest.mark.parametrize("port", [1024, 8081, 65535])
async def test_service_connection_is_authenticated_immutable_and_read_only(port):
    """Service reuses stored credentials without probing or changing the target application."""
    runtime, store = ServicesRuntime(), FakeLifecycleStore()
    service = SandboxService(runtime, store)
    created = await service.create()
    before = dict(store.records)
    result = await service.get_service_endpoint(created.sandbox_id, port)
    assert result.port == port and result.auth_required is True
    assert result.url == f"http://127.0.0.1:49153/services/{port}/"
    same_secret = result.access_token == runtime.specs[0].access_token
    assert same_secret and result.access_token not in repr(result)
    assert store.records == before
    with pytest.raises(FrozenInstanceError):
        result.port = 1025


@pytest.mark.anyio
@pytest.mark.parametrize("port", [0, -1, 80, 1023, 8080, 65536, True, 1024.0, "1024", None])
async def test_service_port_validation_precedes_runtime_and_storage(port):
    """Direct Service calls cannot route reserved or non-integer application ports."""
    runtime, store = Mock(), Mock()
    with pytest.raises(ValueError):
        await SandboxService(runtime, store).get_service_endpoint("sbx_" + "a" * 32, port)
    assert not runtime.mock_calls and not store.mock_calls


@pytest.mark.anyio
async def test_api_delivers_service_credential_only_after_admin_authentication():
    """No-store responses expose credentials only to the administrator, never ordinary query."""
    runtime, store = ServicesRuntime(), FakeLifecycleStore()
    app = create_test_app(runtime, store=store, auth_enabled=True, api_key=ADMIN, reaper_enabled=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://control") as client:
        auth = {"Authorization": "Bearer " + ADMIN}
        created = success_data(await client.post("/v1/sandboxes", headers=auth))
        sandbox_id = created["sandbox_id"]
        path = f"/v1/sandboxes/{sandbox_id}/services/3000/endpoint"
        assert (await client.get(path)).status_code == 401
        response = await client.get(path, headers=auth)
        assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
        data = success_data(response)
        token = data.pop("access_token")
        assert data == {"sandbox_id": sandbox_id, "port": 3000, "url": "http://127.0.0.1:49153/services/3000/", "auth_required": True}
        public = await client.get(f"/v1/sandboxes/{sandbox_id}", headers=auth)
        assert token not in public.text


@pytest.mark.anyio
@pytest.mark.parametrize("raw", ["0", "80", "1023", "8080", "65536", "01024", "+1024", "true", "1.5", "655350"])
async def test_api_rejects_ambiguous_ports_after_auth_without_business_calls(raw):
    """HTTP port parsing is strict and remains behind the administrator boundary."""
    runtime, store = Mock(), Mock()
    app = create_test_app(runtime, store=store, auth_enabled=True, api_key=ADMIN, reaper_enabled=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://control") as client:
        path = "/v1/sandboxes/sbx_" + "a" * 32 + f"/services/{raw}/endpoint"
        assert (await client.get(path)).status_code == 401
        response = await client.get(path, headers={"Authorization": "Bearer " + ADMIN})
        assert response.status_code == 400 and failure_body(response)["message"] == "invalid service port"
    assert not store.mock_calls and not runtime.mock_calls


@pytest.mark.anyio
async def test_old_authenticated_proxy_keeps_agent_endpoint_but_rejects_service():
    """Absence of service capability does not remove the previous Agent access contract."""
    runtime, store = CredentialRuntime(), FakeLifecycleStore()
    service = SandboxService(runtime, store)
    created = await service.create()
    assert (await service.get_endpoint(created.sandbox_id)).auth_required is True
    app = create_test_app(runtime, store=store, auth_enabled=True, api_key=ADMIN, reaper_enabled=False)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://control", headers={"Authorization": "Bearer " + ADMIN}) as client:
        response = await client.get(f"/v1/sandboxes/{created.sandbox_id}/services/3000/endpoint")
    assert response.status_code == 409 and response.headers["cache-control"] == "no-store"
    assert_failure(response, "proxy does not support service forwarding; recreate sandbox")


@pytest.mark.anyio
@pytest.mark.parametrize("fault", ["missing_token", "transaction", "identity", "timeout"])
async def test_service_endpoint_never_bypasses_existing_identity_checks(fault):
    """Conflicts, credential failures and deadlines cannot yield a service URL."""
    runtime, store = ServicesRuntime(), FakeLifecycleStore()
    service = SandboxService(runtime, store)
    created = await service.create()
    original = await runtime.get_endpoint(created.sandbox_id)
    if fault == "missing_token":
        store.credentials.clear()
    else:
        async def damaged(sandbox_id):
            """Provide a controlled inconsistent observation or wait for API cancellation."""
            if fault == "timeout":
                await asyncio.Event().wait()
            return replace(original, **({"transaction_id": "txn_" + "f" * 32} if fault == "transaction" else {"sandbox_id": "sbx_" + "f" * 32}))
        runtime.get_endpoint = damaged
    app = create_test_app(runtime, store=store, auth_enabled=True, api_key=ADMIN, reaper_enabled=False, sandbox_query_timeout=0.01)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://control", headers={"Authorization": "Bearer " + ADMIN}) as client:
        response = await client.get(f"/v1/sandboxes/{created.sandbox_id}/services/3000/endpoint")
        malformed = await client.get("/v1/sandboxes/bad/services/3000/endpoint")
    assert malformed.status_code == 400
    assert_failure(malformed, "invalid sandbox ID")
    assert response.status_code == {"missing_token": 503, "transaction": 409, "identity": 503, "timeout": 504}[fault]
    assert runtime.specs[0].access_token not in response.text


def services_client():
    """Equip all inspected resource identities and the exact image with matching capability."""
    client = authenticated_client()
    for resource in [client.sandbox, client.proxy, *client.networks.resources.values()]:
        resource.attrs.get("Config", {}).get("Labels", resource.attrs.get("Labels", {}))[SERVICES_LABEL] = "1"
    image_get = client.images.get
    image = image_get("ignored")
    image.attrs["Config"]["Labels"][IMAGE_LABEL] = "1"
    client.images.get = lambda _: image
    return client


@pytest.mark.anyio
async def test_runtime_recovers_capability_from_immutable_image_and_resource_facts():
    """A fresh Runtime derives service support without creation-memory or registry lookups."""
    client = services_client()
    result = await DockerRuntime(lambda: client).get_endpoint(SPEC.sandbox_id)
    assert result.services_version == "1" and client.close_calls == 1
    assert result.access_token is None


@pytest.mark.anyio
@pytest.mark.parametrize("fault", ["missing_resource", "unknown_version", "missing_image", "unknown_image"])
async def test_runtime_refuses_damaged_capability(fault):
    """Contradictory immutable markers cannot produce a trusted service connection."""
    client = services_client()
    if fault == "missing_resource":
        del client.proxy.attrs["Config"]["Labels"][SERVICES_LABEL]
    elif fault == "unknown_version":
        client.proxy.attrs["Config"]["Labels"][SERVICES_LABEL] = "2"
    else:
        labels = client.images.get("ignored").attrs["Config"]["Labels"]
        if fault == "missing_image":
            del labels[IMAGE_LABEL]
        else:
            labels[IMAGE_LABEL] = "2"
    with pytest.raises(SandboxEndpointUnavailable):
        await DockerRuntime(lambda: client).get_endpoint(SPEC.sandbox_id)
    assert client.close_calls == 1


@pytest.mark.anyio
async def test_creation_rejects_old_auth_only_image_before_resource_mutation():
    """Matching the old authentication version alone is insufficient for a new proxy."""
    client = RecordingClient()
    original = client.images.get

    def auth_only(name):
        """Expose an old image with authentication but no service-forwarding contract."""
        image = original(name)
        image.attrs["Config"]["Labels"].pop(IMAGE_LABEL, None)
        return image

    client.images.get = auth_only
    with pytest.raises(SandboxImageUnavailable):
        await DockerRuntime(lambda: client).create(make_spec())
    assert not client.networks.create_calls


@pytest.mark.anyio
async def test_both_entry_modes_survive_control_plane_reconfiguration(tmp_path, monkeypatch):
    """Both endpoint APIs keep the creation mode and credential of each original instance."""
    from control_plane.services import sandbox_creation
    from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore

    store, runtime = SQLiteLifecycleStore(tmp_path / "modes.sqlite3"), ServicesRuntime()
    await store.initialize()
    protected = await SandboxService(runtime, store).create()

    def forbidden(size):
        """Fail if a credential is generated for the disabled instance or during lookup."""
        pytest.fail("unexpected credential generation")

    monkeypatch.setattr(sandbox_creation.secrets, "token_urlsafe", forbidden)
    app = create_test_app(runtime, store=store, instance_auth_enabled=False, auth_enabled=True, api_key=ADMIN)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        headers = {"Authorization": "Bearer " + ADMIN}
        assert (await client.post("/v1/sandboxes", headers=headers, json={"instance_auth_enabled": True})).status_code == 400
        disabled = success_data(await client.post("/v1/sandboxes", headers=headers))["sandbox_id"]
        assert runtime.specs[-1].access_token is None
        assert await store.get_credential(disabled, runtime.specs[-1].transaction_id) is None
        for sandbox_id, enabled, token in [(disabled, False, None), (protected.sandbox_id, True, runtime.specs[0].access_token)]:
            for suffix in ("/endpoint", "/services/3000/endpoint"):
                path = f"/v1/sandboxes/{sandbox_id}{suffix}"
                assert (await client.get(path)).status_code == 401
                response = await client.get(path, headers=headers)
                assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
                data = success_data(response)
                assert data["auth_required"] is enabled and data["access_token"] == token
    reopened = SandboxService(runtime, SQLiteLifecycleStore(store.database_path))
    endpoint = await reopened.get_service_endpoint(disabled, 65535)
    assert endpoint.url == "http://127.0.0.1:49153/services/65535/"
    assert endpoint.auth_required is False and endpoint.access_token is None
