"""Immutable response records and strict HTTP payload conversion."""

import base64
import binascii
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .errors import ProtocolError


def _object(payload: object) -> dict[str, object]:
    """Require a JSON object while leaving future response keys compatible."""
    if not isinstance(payload, dict):
        raise ProtocolError()
    return payload


def _string(value: object, *, nonempty: bool = False) -> str:
    """Require a string, optionally excluding empty protocol states."""
    if not isinstance(value, str) or (nonempty and not value):
        raise ProtocolError()
    return value


def _optional_string(value: object) -> str | None:
    """Accept explicitly nullable response diagnostics without coercion."""
    return None if value is None else _string(value)


def _resource_id(value: object, prefix: str, expected_id: str | None = None) -> str:
    """Check an opaque resource ID and optional request-response identity."""
    resource_id = _string(value)
    if re.fullmatch(prefix + r"_[0-9a-f]{32}", resource_id) is None:
        raise ProtocolError()
    if expected_id is not None and resource_id != expected_id:
        raise ProtocolError()
    return resource_id


def _utc_datetime(value: object, *, exact_microseconds: bool = False) -> datetime:
    """Parse explicit RFC3339 UTC times, rejecting precision loss for pagination keys."""
    timestamp = _string(value)
    fraction = r"[0-9]{1,6}" if exact_microseconds else r"[0-9]+"
    if re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}" + rf"(?:\.{fraction})?(?:Z|\+00:00)",
        timestamp,
    ) is None:
        raise ProtocolError()
    try:
        return datetime.fromisoformat(timestamp).astimezone(timezone.utc)
    except ValueError:
        raise ProtocolError() from None


def _validate_endpoint_auth(auth_required: object, access_token: object) -> None:
    """Require either a protected endpoint with a token or explicit anonymous access."""
    if auth_required is False and access_token is None:
        return
    if (auth_required is not True or not isinstance(access_token, str)
            or re.fullmatch(r"[A-Za-z0-9_-]{43}", access_token) is None):
        raise ProtocolError()


@dataclass(frozen=True)
class EndpointConnection:
    """Validated local instance endpoint and its optional request-scoped token."""

    sandbox_id: str
    url: str
    auth_required: bool
    access_token: str | None = field(repr=False)

    def __post_init__(self) -> None:
        """Check the local routing identity and auth metadata even for direct construction."""
        _resource_id(self.sandbox_id, "sbx")
        match = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{0,4})/?", self.url) if isinstance(self.url, str) else None
        if match is None or int(match[1]) > 65535:
            raise ProtocolError()
        _validate_endpoint_auth(self.auth_required, self.access_token)
        object.__setattr__(self, "url", self.url.rstrip("/"))

    @classmethod
    def from_payload(cls, payload: object, *, expected_id: str | None = None) -> "EndpointConnection":
        """Require explicit auth metadata and the requested sandbox identity."""
        data = _object(payload)
        if "access_token" not in data:
            raise ProtocolError()
        return cls(
            _resource_id(data.get("sandbox_id"), "sbx", expected_id),
            data.get("url"), data.get("auth_required"), data["access_token"],
        )


@dataclass(frozen=True)
class ServiceConnection:
    """A validated HTTP application prefix with the instance's optional token."""

    sandbox_id: str
    port: int
    url: str
    auth_required: bool
    access_token: str | None = field(repr=False)

    def __post_init__(self) -> None:
        """Require canonical local routing and valid auth metadata even for direct callers."""
        _resource_id(self.sandbox_id, "sbx")
        if type(self.port) is not int or not 1024 <= self.port <= 65535 or self.port == 8080:
            raise ProtocolError()
        # Match the original string so URL normalization cannot hide encoded paths,
        # userinfo, empty query/fragment delimiters or alternate loopback spellings.
        match = re.fullmatch(
            rf"http://127\.0\.0\.1:([1-9][0-9]{{0,4}})/services/{self.port}/", self.url,
        ) if isinstance(self.url, str) else None
        if match is None or int(match[1]) > 65535:
            raise ProtocolError()
        _validate_endpoint_auth(self.auth_required, self.access_token)

    @classmethod
    def from_payload(
        cls, payload: object, *, expected_id: str | None = None, expected_port: int | None = None,
    ) -> "ServiceConnection":
        """Validate service auth metadata against the requested identity and port."""
        data = _object(payload)
        if "access_token" not in data:
            raise ProtocolError()
        connection = cls(
            _resource_id(data.get("sandbox_id"), "sbx", expected_id), data.get("port"),
            data.get("url"), data.get("auth_required"), data["access_token"],
        )
        if expected_port is not None and connection.port != expected_port:
            raise ProtocolError()
        return connection


@dataclass(frozen=True)
class SandboxInfo:
    """Control-plane sandbox metadata, including nullable legacy time pairs."""

    sandbox_id: str
    status: str
    created_at: datetime | None
    expires_at: datetime | None
    reason: str | None = None
    message: str | None = None
    workspace_id: str | None = None

    @classmethod
    def from_payload(
        cls,
        payload: object,
        *,
        expected_id: str | None = None,
        creation: bool = False,
    ) -> "SandboxInfo":
        """Validate sandbox response identity, metadata and paired UTC times."""
        data = _object(payload)
        if "created_at" not in data or "expires_at" not in data:
            raise ProtocolError()
        created_at, expires_at = data["created_at"], data["expires_at"]
        if created_at is None and expires_at is None and not creation:
            created, expires = None, None
        else:
            created, expires = _utc_datetime(created_at), _utc_datetime(expires_at)
        workspace_id = data.get("workspace_id")
        return cls(
            sandbox_id=_resource_id(data.get("sandbox_id"), "sbx", expected_id),
            status=_string(data.get("status"), nonempty=True),
            created_at=created,
            expires_at=expires,
            reason=_optional_string(data.get("reason")),
            message=_optional_string(data.get("message")),
            workspace_id=None if workspace_id is None else _resource_id(workspace_id, "wsp"),
        )


@dataclass(frozen=True)
class WorkspaceInfo:
    """Workspace metadata and the sandbox currently holding it, if any."""

    workspace_id: str
    status: str
    created_at: datetime
    sandbox_id: str | None = None

    @classmethod
    def from_payload(
        cls, payload: object, *, expected_id: str | None = None, for_listing: bool = False,
    ) -> "WorkspaceInfo":
        """Require explicit workspace identity, holder and UTC creation time."""
        data = _object(payload)
        if "sandbox_id" not in data:
            raise ProtocolError()
        sandbox_id = data["sandbox_id"]
        status = _string(data.get("status"), nonempty=True)
        if for_listing and (
            status not in ("pending", "available", "occupied", "deleting")
            or (status == "occupied") != (sandbox_id is not None)
        ):
            raise ProtocolError()
        return cls(
            workspace_id=_resource_id(data.get("workspace_id"), "wsp", expected_id),
            status=status,
            created_at=_utc_datetime(data.get("created_at"), exact_microseconds=for_listing),
            sandbox_id=None if sandbox_id is None else _resource_id(sandbox_id, "sbx"),
        )


@dataclass(frozen=True)
class CommandResult:
    """A completed command with its exit status and plain-text output."""

    exit_code: int
    stdout: str
    stderr: str

    @classmethod
    def from_payload(cls, payload: object, *, expected_id: str | None = None) -> "CommandResult":
        """Parse command output without treating nonzero exits as SDK errors."""
        data = _object(payload)
        exit_code = data.get("exit_code")
        if type(exit_code) is not int:
            raise ProtocolError()
        return cls(exit_code, _string(data.get("stdout")), _string(data.get("stderr")))


@dataclass(frozen=True)
class RenewalResult:
    """The persisted UTC expiry returned by a sandbox renewal."""

    sandbox_id: str
    expires_at: datetime

    @classmethod
    def from_payload(cls, payload: object, *, expected_id: str | None = None) -> "RenewalResult":
        """Validate renewal identity and its explicit UTC expiry."""
        data = _object(payload)
        return cls(
            _resource_id(data.get("sandbox_id"), "sbx", expected_id),
            _utc_datetime(data.get("expires_at")),
        )


@dataclass(frozen=True)
class ReadyResult:
    """A successful readiness probe for the requested sandbox."""

    sandbox_id: str
    status: str = "ready"

    @classmethod
    def from_payload(cls, payload: object, *, expected_id: str | None = None) -> "ReadyResult":
        """Require the explicit ready state instead of accepting other states."""
        data = _object(payload)
        if data.get("status") != "ready":
            raise ProtocolError()
        return cls(_resource_id(data.get("sandbox_id"), "sbx", expected_id))


def _cursor_position(value: object, id_prefix: str) -> tuple[int, str]:
    """Validate a bounded canonical v1 cursor for the requested resource kind."""
    if type(value) is not str or len(value) > 256 or re.fullmatch(r"v1\.[A-Za-z0-9_-]+", value) is None:
        raise ProtocolError()
    try:
        encoded = value[3:]
        raw = base64.b64decode(encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True)
        position = json.loads(raw.decode("ascii"))
        if (type(position) is not list or len(position) != 2 or type(position[0]) is not int
                or not -62135596800000000 <= position[0] <= 253402300799999999):
            raise ProtocolError()
        resource_id = _resource_id(position[1], id_prefix)
        canonical = base64.urlsafe_b64encode(json.dumps(position, separators=(",", ":")).encode("ascii")).decode("ascii").rstrip("=")
        if encoded != canonical:
            raise ProtocolError()
    except (ValueError, UnicodeError, binascii.Error, RecursionError):
        raise ProtocolError() from None
    return position[0], resource_id


def _list_position(created_at: datetime, resource_id: str) -> tuple[int, str]:
    """Compute exact integer UTC microseconds for ordering and cursor consistency."""
    delta = created_at - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds, resource_id


def _page_rows(data: dict[str, object], limit: int) -> list[object]:
    """Require explicit items and continuation fields within the requested row limit."""
    rows = data.get("items")
    if type(rows) is not list or len(rows) > limit or "next_cursor" not in data:
        raise ProtocolError()
    return rows


def _page_continuation(
    positions: tuple[tuple[int, str], ...], limit: int, cursor: str | None,
    continuation: object, id_prefix: str,
) -> str | None:
    """Check ordering, unique IDs and exclusive boundaries before returning the next cursor."""
    if (any(previous >= following for previous, following in zip(positions, positions[1:]))
            or len({resource_id for _, resource_id in positions}) != len(positions)):
        raise ProtocolError()
    if cursor is not None and positions and positions[0] <= _cursor_position(cursor, id_prefix):
        raise ProtocolError()
    if continuation is None:
        return None
    next_cursor = _string(continuation)
    if not positions or len(positions) != limit or _cursor_position(next_cursor, id_prefix) != positions[-1]:
        raise ProtocolError()
    return next_cursor


@dataclass(frozen=True)
class WorkspaceListPage:
    """One page of persisted workspace metadata and its optional continuation."""

    items: tuple[WorkspaceInfo, ...]
    next_cursor: str | None

    @classmethod
    def from_payload(cls, payload: object, *, limit: int = 20, cursor: str | None = None) -> "WorkspaceListPage":
        """Parse workspace facts and verify their order and workspace-specific boundaries."""
        data = _object(payload)
        items = tuple(WorkspaceInfo.from_payload(row, for_listing=True) for row in _page_rows(data, limit))
        positions = tuple(_list_position(row.created_at, row.workspace_id) for row in items)
        return cls(items, _page_continuation(positions, limit, cursor, data["next_cursor"], "wsp"))


@dataclass(frozen=True)
class SandboxManagementSummary:
    """Database management facts, independent of observed container status and readiness."""

    sandbox_id: str
    management_state: str
    created_at: datetime
    expires_at: datetime
    workspace_id: str | None

    @classmethod
    def from_payload(cls, payload: object) -> "SandboxManagementSummary":
        """Require every public summary field, ordered UTC times and valid opaque IDs."""
        data = _object(payload)
        if not {"sandbox_id", "management_state", "created_at", "expires_at", "workspace_id"} <= data.keys():
            raise ProtocolError()
        state = data["management_state"]
        if state not in ("pending", "active", "deleting"):
            raise ProtocolError()
        created = _utc_datetime(data["created_at"], exact_microseconds=True)
        expires = _utc_datetime(data["expires_at"], exact_microseconds=True)
        if expires < created:
            raise ProtocolError()
        workspace = data["workspace_id"]
        return cls(_resource_id(data["sandbox_id"], "sbx"), state, created, expires,
                   None if workspace is None else _resource_id(workspace, "wsp"))


@dataclass(frozen=True)
class SandboxListPage:
    """One immutable page and capacity observation; later pages may see concurrent changes."""

    items: tuple[SandboxManagementSummary, ...]
    next_cursor: str | None
    managed_count: int
    max_instances: int

    @classmethod
    def from_payload(cls, payload: object, *, limit: int = 20, cursor: str | None = None) -> "SandboxListPage":
        """Check counts, bounds, strict ordering and continuation against the requested page."""
        data = _object(payload)
        rows = _page_rows(data, limit)
        count, maximum = data.get("managed_count"), data.get("max_instances")
        if (type(count) is not int
                or not len(rows) <= count <= 2**63 - 1
                or type(maximum) is not int or not 1 <= maximum <= 1024):
            raise ProtocolError()
        items = tuple(SandboxManagementSummary.from_payload(row) for row in rows)
        positions = tuple(_list_position(row.created_at, row.sandbox_id) for row in items)
        continuation = _page_continuation(positions, limit, cursor, data["next_cursor"], "sbx")
        if cursor is None and (
            len(items) != min(limit, count) or (continuation is not None) != (count > limit)
        ):
            raise ProtocolError()
        if continuation is not None and count <= len(items):
            raise ProtocolError()
        # count may exceed a newly lowered maximum: this is valid persisted state.
        return cls(items, continuation, count, maximum)
