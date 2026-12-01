"""Docker credential checks for current endpoint facts and creation preflight."""

import hashlib
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from control_plane.domain.errors import SandboxCreateFailed, SandboxEndpointUnavailable, SandboxImageUnavailable
from control_plane.runtime.docker.docker_runtime import DockerRuntime
from control_plane.tests.runtime.fakes import (
    EndpointClient,
    ENDPOINT_SPEC as SPEC,
)
from control_plane.tests.runtime.fakes import (
    EgressCreationClient,
    RecordingClient,
    make_spec,
)
from control_plane.tests.runtime.fakes import (
    AUTH_LABEL,
    TOKEN,
    authenticated_client,
)

@pytest.mark.anyio
async def test_endpoint_exposes_digest_and_current_identity_without_token() -> None:
    """Runtime returns configured protection proof while withholding the credential itself."""
    endpoint = await DockerRuntime(authenticated_client).get_endpoint(SPEC.sandbox_id)
    assert endpoint.auth_required is True
    assert endpoint.access_token is None
    assert endpoint.auth_version == "1"
    assert endpoint.transaction_id == SPEC.transaction_id
    assert endpoint.created_at == datetime(2026, 10, 19, 8, tzinfo=UTC)
    assert endpoint.credential_digest == hashlib.sha256(TOKEN.encode("ascii")).hexdigest()
    assert TOKEN not in repr(endpoint)


@pytest.mark.anyio
@pytest.mark.parametrize("case", ["missing_marker", "unknown_marker", "token", "version", "duplicate", "image", "time", "all_markers_missing"])
async def test_authenticated_entry_rejects_inconsistent_current_facts(case: str) -> None:
    """Modified proxy facts never permit fallback to anonymous legacy access."""
    client = authenticated_client()
    if case == "all_markers_missing":
        for resource in [client.sandbox, client.proxy, *client.networks.resources.values()]:
            del resource.attrs.get("Config", {}).get("Labels", resource.attrs.get("Labels", {}))[AUTH_LABEL]
    elif case == "missing_marker":
        del client.sandbox.attrs["Config"]["Labels"][AUTH_LABEL]
    elif case == "unknown_marker":
        client.proxy.attrs["Config"]["Labels"][AUTH_LABEL] = "2"
    elif case == "token":
        client.proxy.attrs["Config"]["Env"][0] = "SANDBOX_ACCESS_TOKEN=invalid"
    elif case == "version":
        client.proxy.attrs["Config"]["Env"][1] = "SANDBOX_PROXY_AUTH_VERSION=2"
    elif case == "duplicate":
        client.proxy.attrs["Config"]["Env"].append(f"SANDBOX_ACCESS_TOKEN={TOKEN}")
    elif case == "image":
        client.images.get = lambda _: SimpleNamespace(id=client.proxy.attrs["Image"], attrs={"Config": {"Labels": {}}})
    else:
        client.proxy.attrs["Config"]["Labels"]["io.agent-sandbox.created-at"] = "2026-10-19T08:00:01Z"
    with pytest.raises(SandboxEndpointUnavailable):
        await DockerRuntime(lambda: client).get_endpoint(SPEC.sandbox_id)


@pytest.mark.anyio
async def test_creation_pins_labeled_proxy_image_and_limits_secret_to_proxy_env() -> None:
    """Creation pins the verified image and puts credentials only in proxy configuration."""
    client = RecordingClient()
    await DockerRuntime(lambda: client).create(replace(make_spec(), access_token=TOKEN))
    main, proxy = client.containers.create_calls
    assert proxy["image"] == "sha256:" + "a" * 64
    assert proxy["environment"] == {"SANDBOX_ACCESS_TOKEN": TOKEN, "SANDBOX_PROXY_AUTH_VERSION": "1"}
    assert "SANDBOX_ACCESS_TOKEN" not in main.get("environment", {})
    for call in [*client.networks.create_calls, *client.volumes.create_calls, main, proxy]:
        assert call["labels"][AUTH_LABEL] == "1"
        assert TOKEN not in repr(call["labels"])


@pytest.mark.anyio
@pytest.mark.parametrize("labels", [{}, None])
async def test_creation_rejects_unlabeled_proxy_before_resource_mutation(labels) -> None:
    """An old proxy image cannot satisfy the new fixed image preflight."""
    client = RecordingClient()
    client.images.get = lambda _: SimpleNamespace(id="sha256:" + "a" * 64, attrs={"Config": {"Labels": labels}})
    with pytest.raises(SandboxImageUnavailable):
        await DockerRuntime(lambda: client).create(replace(make_spec(), access_token=TOKEN))
    assert not client.networks.create_calls


@pytest.mark.anyio
@pytest.mark.parametrize("marker", [None, "2"])
async def test_delete_does_not_treat_auth_markers_as_cleanup_authority(marker: str | None) -> None:
    """Exact owned survivors remain reclaimable when protection metadata is missing or corrupt."""
    from control_plane.tests.runtime.fakes import (
        DeletionClient,
        DeletionState,
        DELETE_SPEC,
    )

    state = DeletionState()
    client = DeletionClient(state)
    for group in state.resources.values():
        for resource in group.values():
            labels = resource.attrs.get("Config", {}).get("Labels", resource.attrs.get("Labels", {}))
            if marker is not None:
                labels[AUTH_LABEL] = marker
    await DockerRuntime(lambda: client).delete(
        DELETE_SPEC.sandbox_id, delete_workspace=True,
        expected_transaction_id=DELETE_SPEC.transaction_id,
    )
    assert all(not group for group in state.resources.values())


@pytest.mark.anyio
async def test_inspection_rejects_auth_conflict_while_retaining_partial_inventory() -> None:
    """Recovery refuses inconsistent protection without weakening legacy partial cleanup checks."""
    client = authenticated_client()
    client.proxy.attrs["Config"]["Env"][1] = "SANDBOX_PROXY_AUTH_VERSION=2"
    result = await DockerRuntime(lambda: client).inspect_resources(
        SPEC.sandbox_id, expected_transaction_id=SPEC.transaction_id,
    )
    assert result.classification == "conflict"
    assert result.reason == "endpoint_auth_configuration_conflict"


@pytest.mark.anyio
async def test_legacy_image_without_labels_remains_readable_by_runtime():
    """Docker's null image Labels means legacy metadata, not a broken query."""
    client = EndpointClient()
    client.proxy.attrs["Image"] = "sha256:" + "c" * 64
    client.images = SimpleNamespace(get=lambda _: SimpleNamespace(id=client.proxy.attrs["Image"], attrs={"Config": {"Labels": None}}))
    endpoint = await DockerRuntime(lambda: client).get_endpoint(SPEC.sandbox_id)
    assert endpoint.auth_required is False
    assert endpoint.access_token is None


DISABLED_IMAGE_LABEL = "io.agent-sandbox.proxy-auth-disabled-version"


def disabled_client() -> EndpointClient:
    """Configure an owned, inspected proxy with explicit anonymous capability and no credential."""
    client = authenticated_client()
    for resource in [client.sandbox, client.proxy, *client.networks.resources.values()]:
        resource.attrs.get("Config", {}).get("Labels", resource.attrs.get("Labels", {}))[AUTH_LABEL] = "disabled-v1"
    client.proxy.attrs["Config"]["Env"] = ["SANDBOX_PROXY_AUTH_VERSION=disabled-v1"]
    labels = {"io.agent-sandbox.proxy-auth-version": "1", DISABLED_IMAGE_LABEL: "1"}
    client.images.get = lambda _: SimpleNamespace(id=client.proxy.attrs["Image"], attrs={"Config": {"Labels": labels}})
    return client


@pytest.mark.anyio
async def test_explicit_anonymous_endpoint_retains_identity_without_token() -> None:
    """The new marker delivers the verified local entry with an exact transaction and creation time."""
    endpoint = await DockerRuntime(disabled_client).get_endpoint(SPEC.sandbox_id)
    assert endpoint.url == "http://127.0.0.1:49153"
    assert endpoint.auth_required is False
    assert endpoint.auth_version == "disabled-v1"
    assert endpoint.access_token is None and endpoint.credential_digest is None
    assert endpoint.transaction_id == SPEC.transaction_id
    assert endpoint.created_at == datetime(2026, 10, 19, 8, tzinfo=UTC)


@pytest.mark.anyio
@pytest.mark.parametrize("case", ["secret", "empty_secret", "duplicate_mode", "missing_mode",
                                  "mixed_markers", "old_image", "other_transaction"])
async def test_anonymous_endpoint_rejects_inconsistent_facts(case: str) -> None:
    """A mode disagreement, incompatible image or stale transaction prevents anonymous delivery."""
    client = disabled_client()
    env = client.proxy.attrs["Config"]["Env"]
    if case == "secret":
        env.append(f"SANDBOX_ACCESS_TOKEN={TOKEN}")
    elif case == "empty_secret":
        env.append("SANDBOX_ACCESS_TOKEN=")
    elif case == "duplicate_mode":
        env.append("SANDBOX_PROXY_AUTH_VERSION=disabled-v1")
    elif case == "missing_mode":
        env.clear()
    elif case == "mixed_markers":
        client.networks.get("internal-id").attrs["Labels"][AUTH_LABEL] = "1"
    elif case == "old_image":
        del client.images.get("").attrs["Config"]["Labels"][DISABLED_IMAGE_LABEL]
    else:
        client.proxy.attrs["Config"]["Labels"]["io.agent-sandbox.transaction-id"] = "txn_" + "b" * 32
    with pytest.raises(SandboxEndpointUnavailable):
        await DockerRuntime(lambda: client).get_endpoint(SPEC.sandbox_id)


@pytest.mark.anyio
@pytest.mark.parametrize("capable", [True, False])
async def test_anonymous_creation_requires_capable_image_and_omits_token(capable: bool) -> None:
    """A token-free proxy can start only with a pinned, explicitly capable image."""
    spec = replace(make_spec(), instance_auth_enabled=False, access_token=None)
    client = EgressCreationClient(spec)
    image = client.images.get("agent-sandbox-proxy:dev")
    if capable:
        image.attrs["Config"]["Labels"][DISABLED_IMAGE_LABEL] = "1"
    client.images.get = lambda _: image
    if not capable:
        with pytest.raises(SandboxImageUnavailable):
            await DockerRuntime(lambda: client).create(spec)
        assert not client.networks.create_calls
        return
    await DockerRuntime(lambda: client).create(spec)
    main, proxy = client.containers.create_calls
    assert proxy["image"] == image.id
    assert proxy["environment"] == {"SANDBOX_PROXY_AUTH_VERSION": "disabled-v1"}
    for call in [*client.networks.create_calls, *client.volumes.create_calls, main, proxy]:
        assert call["labels"][AUTH_LABEL] == "disabled-v1"


@pytest.mark.anyio
async def test_missing_token_keeps_default_creation_closed() -> None:
    """Omitting a credential in the default mode fails before opening a Docker client."""
    client = RecordingClient()
    with pytest.raises(SandboxCreateFailed):
        await DockerRuntime(lambda: client).create(replace(make_spec(), access_token=None))
    assert not client.events
