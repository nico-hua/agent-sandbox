"""Authorize local entry delivery against the original sandbox transaction."""

import hashlib
import hmac
import re
from dataclasses import replace

from control_plane.domain.endpoint import (
    AUTH_DISABLED_VERSION,
    SandboxAccessCredential,
    SandboxEndpoint,
    SandboxServiceEndpoint,
    _validate_service_port,
)
from control_plane.domain.errors import (
    SandboxEndpointAuthRequired,
    SandboxEndpointAuthUnavailable,
    SandboxEndpointUnavailable,
    SandboxMetadataConflict,
    SandboxServiceUnsupported,
)
from control_plane.domain.sandbox import SandboxLifecycleRecord
from control_plane.runtime.base_runtime import SandboxRuntime
from control_plane.services.sandbox_queries import (
    SandboxQueries,
    identities_match,
    read_lifecycle_record,
    require_public_instance,
)
from control_plane.storage.base import LifecycleStore, LifecycleStoreConflict


def is_legacy_endpoint(endpoint: SandboxEndpoint) -> bool:
    """Recognize the original unmarked observation used only for legacy pending recovery."""
    return (
        endpoint.auth_required is False and endpoint.auth_version is None
        and endpoint.transaction_id is None and endpoint.created_at is None
        and endpoint.credential_digest is None and endpoint.access_token is None
    )


def verified_endpoint_token(
    record: SandboxLifecycleRecord, endpoint: SandboxEndpoint, credential: SandboxAccessCredential | None,
) -> str | None:
    """Verify the original transaction and require consistent evidence for its entry mode."""
    if (
        endpoint.sandbox_id != record.sandbox_id
        or endpoint.transaction_id != record.transaction_id
        or endpoint.created_at != record.created_at
    ):
        raise SandboxMetadataConflict(record.sandbox_id)
    if endpoint.access_token is not None:
        raise SandboxEndpointAuthUnavailable()
    if endpoint.auth_version == AUTH_DISABLED_VERSION:
        if endpoint.auth_required is False and credential is None and endpoint.credential_digest is None:
            return None
        raise SandboxEndpointAuthUnavailable()
    if endpoint.auth_required is not True or endpoint.auth_version != "1" or credential is None:
        raise SandboxEndpointAuthUnavailable()
    if credential.sandbox_id != record.sandbox_id or credential.transaction_id != record.transaction_id:
        raise SandboxMetadataConflict(record.sandbox_id)
    digest = endpoint.credential_digest
    if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise SandboxEndpointAuthUnavailable()
    expected = hashlib.sha256(credential.access_token.encode("ascii")).hexdigest()
    if not hmac.compare_digest(expected, digest):
        raise SandboxEndpointAuthUnavailable()
    return credential.access_token


class EndpointAccess:
    """Deliver only local endpoints with verified runtime and persisted identity."""

    def __init__(self, runtime: SandboxRuntime, store: LifecycleStore, queries: SandboxQueries) -> None:
        """Use the same read policy as other sandbox queries before verifying credentials."""
        self._runtime = runtime
        self._store = store
        self._queries = queries

    async def get_endpoint(self, sandbox_id: str) -> SandboxEndpoint:
        """Deliver a verified entry with its original authentication mode and optional credential."""
        await require_public_instance(self._store, sandbox_id)
        endpoint = await self._runtime.get_endpoint(sandbox_id)
        if endpoint.sandbox_id != sandbox_id:
            raise SandboxEndpointUnavailable()
        if is_legacy_endpoint(endpoint):
            raise SandboxEndpointAuthRequired()
        observed = await self._queries.get(sandbox_id, physical_time=True)
        if observed.transaction_id is None:
            raise SandboxEndpointAuthUnavailable()
        try:
            credential = await self._store.get_credential(sandbox_id, observed.transaction_id)
        except LifecycleStoreConflict as error:
            raise SandboxMetadataConflict(sandbox_id) from error
        except Exception as error:
            raise SandboxEndpointAuthUnavailable() from error
        # A missing credential row also occurs when deletion wins the race. Require
        # the original lifecycle row to still exist after the credential lookup.
        record = await read_lifecycle_record(self._store, sandbox_id)
        if record is None:
            raise SandboxEndpointAuthUnavailable()
        if not identities_match(sandbox_id, record, observed):
            raise SandboxMetadataConflict(sandbox_id)
        return replace(endpoint, access_token=verified_endpoint_token(record, endpoint, credential))

    async def get_service_endpoint(self, sandbox_id: str, port: int) -> SandboxServiceEndpoint:
        """Reuse the verified entry mode and optional credential without contacting the application."""
        _validate_service_port(port)
        try:
            endpoint = await self.get_endpoint(sandbox_id)
        except SandboxEndpointAuthRequired:
            raise SandboxServiceUnsupported() from None
        if endpoint.services_version != "1":
            raise SandboxServiceUnsupported()
        try:
            return SandboxServiceEndpoint(
                sandbox_id, port, endpoint.url + f"/services/{port}/", endpoint.auth_required, endpoint.access_token,
            )
        except (ValueError, TypeError) as error:
            raise SandboxEndpointUnavailable() from error
