"""Canonical keyset positions for persisted management lists."""

import base64
import binascii
import json
import re
from datetime import UTC, datetime

from control_plane.domain.validation import _validate_integer


def _encode_position(micros: int, resource_id: str) -> str:
    """Serialize the v1 pair as compact ASCII JSON in unpadded URL-safe base64."""
    raw = json.dumps([micros, resource_id], separators=(",", ":")).encode("ascii")
    return "v1." + base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def encode_list_cursor(created_at: datetime, resource_id: str) -> str:
    """Encode the last visible row's exact signed epoch microseconds and public ID."""
    delta = created_at - datetime(1970, 1, 1, tzinfo=UTC)
    micros = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    return _encode_position(micros, resource_id)


def validate_list_query(
    limit: int, cursor: str | None, *, id_prefix: str, resource: str,
) -> tuple[int, str] | None:
    """Validate page size and require a canonical cursor for the requested resource."""
    _validate_integer(limit, 1, 100, "limit")
    if cursor is None:
        return None
    error = f"invalid {resource} list cursor"
    if type(cursor) is not str or len(cursor) > 256 or re.fullmatch(r"v1\.[A-Za-z0-9_-]+", cursor) is None:
        raise ValueError(error)
    try:
        encoded = cursor[3:]
        raw = base64.b64decode(encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True)
        position = json.loads(raw.decode("ascii"))
        if type(position) is not list or len(position) != 2:
            raise ValueError()
        micros, resource_id = position
        if type(micros) is not int or not -62135596800000000 <= micros <= 253402300799999999:
            raise ValueError()
        if type(resource_id) is not str or re.fullmatch(id_prefix + r"[0-9a-f]{32}", resource_id) is None:
            raise ValueError()
        if cursor != _encode_position(micros, resource_id):
            raise ValueError()
    except (ValueError, UnicodeError, binascii.Error, RecursionError):
        raise ValueError(error) from None
    return micros, resource_id
