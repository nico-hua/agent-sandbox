"""Load a snapshot of trusted control-plane configuration at assembly time."""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from pathlib import Path
from types import MappingProxyType

from dotenv import dotenv_values

from control_plane.config.defaults import (
    DEFAULT_CREATE_QUEUE_TIMEOUT_SECONDS,
    DEFAULT_MAX_CONCURRENT_CREATES,
    DEFAULT_MAX_INSTANCES,
    DEFAULT_POOL_COOLDOWN_SECONDS,
    DEFAULT_POOL_MIN_SAMPLES,
    DEFAULT_POOL_WINDOW_SECONDS,
    DEFAULT_REAPER_BATCH_LIMIT,
    DEFAULT_REAPER_INTERVAL_SECONDS,
)

CONTROL_PLANE_DIR = Path(__file__).resolve().parents[1]
ENV_FILE = CONTROL_PLANE_DIR / ".env"
DEFAULT_DATABASE_PATH = CONTROL_PLANE_DIR / ".local" / "lifecycle.sqlite3"
ENV_PREFIX = "AGENT_SANDBOX_"
UNSET_API_KEY = object()


def validate_reaper_config(
    enabled: bool, interval_seconds: float, batch_limit: int,
) -> None:
    """Reject coercions and unsupported delay or SQLite batch-size values eagerly."""
    if type(enabled) is not bool:
        raise ValueError("reaper enabled must be a boolean")
    if type(interval_seconds) not in (int, float):
        raise ValueError("reaper interval must be a positive finite number")
    try:
        finite_interval = math.isfinite(interval_seconds)
    except OverflowError:
        finite_interval = False
    if not finite_interval or interval_seconds <= 0:
        raise ValueError("reaper interval must be a positive finite number")
    if type(batch_limit) is not int or not 1 <= batch_limit <= 2**63 - 1:
        raise ValueError("reaper batch limit must be a positive SQLite integer")


def _parse_bool(value: str) -> bool:
    """Read an explicit true or false value, independent of case."""
    return {"true": True, "false": False}[value.strip().lower()]


def validate_warm_pool_size(value: int) -> None:
    """Bound the number of preallocated instances by the supported registry size."""
    if type(value) is not int or not 0 <= value <= 1024:
        raise ValueError("warm_pool_size must be an integer between 0 and 1024")


def validate_pool_policy(
    fixed_size: int, minimum: int | None, maximum: int | None,
    window_seconds: float, min_samples: int, cooldown_seconds: float,
) -> None:
    """Require paired adaptive bounds and meaningful finite window settings."""
    validate_warm_pool_size(fixed_size)
    if minimum is not None or maximum is not None:
        if type(minimum) is not int or type(maximum) is not int or not 0 <= minimum <= maximum <= 1024:
            raise ValueError("warm_pool_min_size and warm_pool_max_size must satisfy 0 <= min <= max <= 1024")
    if type(window_seconds) not in (float, int) or not 0.001 <= window_seconds < math.inf:
        raise ValueError("warm_pool_window_seconds must be finite and at least 0.001")
    if type(min_samples) is not int or min_samples < 1:
        raise ValueError("warm_pool_min_samples must be a positive integer")
    if type(cooldown_seconds) not in (float, int) or not 0 <= cooldown_seconds < math.inf:
        raise ValueError("warm_pool_cooldown_seconds must be nonnegative and finite")


def validate_create_queue(size: int, timeout_seconds: float) -> None:
    """Require a bounded request count and a positive finite wait."""
    if type(size) is not int or size < 0:
        raise ValueError("create_queue_size must be a nonnegative integer")
    if type(timeout_seconds) not in (float, int) or not 0 < timeout_seconds < math.inf:
        raise ValueError("create_queue_timeout_seconds must be positive and finite")


def _parse_budget(value: str) -> int:
    """Require an explicit positive decimal integer for enabled budget dimensions."""
    value = value.strip()
    if not value.isascii() or not value.isdecimal():
        raise ValueError("expected a positive integer")
    amount = int(value)
    if amount <= 0:
        raise ValueError("expected a positive integer")
    return amount


def _parse_environments(value: str) -> Mapping[str, str]:
    """Read a JSON object and leave image policy checks to the runtime."""
    images = json.loads(value)
    if not isinstance(images, dict):
        raise TypeError("expected a JSON object")
    return MappingProxyType(images)


@dataclass(frozen=True)
class ControlPlaneSettings:
    """Hold settings that the application consumes when assembling its dependencies."""

    runtime: str = "docker"
    readiness_timeout: float = field(default=1.0, metadata={"parse": float})
    sandbox_query_timeout: float = field(default=1.0, metadata={"parse": float})
    database_path: str | Path = DEFAULT_DATABASE_PATH
    reaper_enabled: bool = field(default=True, metadata={"parse": _parse_bool})
    reaper_interval_seconds: float = field(default=DEFAULT_REAPER_INTERVAL_SECONDS, metadata={"parse": float})
    reaper_batch_limit: int = field(default=DEFAULT_REAPER_BATCH_LIMIT, metadata={"parse": int})
    pending_recovery_enabled: bool = field(default=False, metadata={"parse": _parse_bool})
    pending_recovery_batch_limit: int = field(default=100, metadata={"parse": int})
    max_concurrent_creates: int = field(default=DEFAULT_MAX_CONCURRENT_CREATES, metadata={"parse": int})
    max_instances: int = field(default=DEFAULT_MAX_INSTANCES, metadata={"parse": int})
    warm_pool_size: int = field(default=0, metadata={"parse": int})
    warm_pool_min_size: int | None = field(default=None, metadata={"parse": int})
    warm_pool_max_size: int | None = field(default=None, metadata={"parse": int})
    warm_pool_window_seconds: float = field(default=DEFAULT_POOL_WINDOW_SECONDS, metadata={"parse": float})
    warm_pool_min_samples: int = field(default=DEFAULT_POOL_MIN_SAMPLES, metadata={"parse": int})
    warm_pool_cooldown_seconds: float = field(default=DEFAULT_POOL_COOLDOWN_SECONDS, metadata={"parse": float})
    create_queue_size: int = field(default=0, metadata={"parse": int})
    create_queue_timeout_seconds: float = field(default=DEFAULT_CREATE_QUEUE_TIMEOUT_SECONDS, metadata={"parse": float})
    budget_cpu_millis: int | None = field(default=None, metadata={"parse": _parse_budget})
    budget_memory_mib: int | None = field(default=None, metadata={"parse": _parse_budget})
    budget_pids: int | None = field(default=None, metadata={"parse": _parse_budget})
    budget_containers: int | None = field(default=None, metadata={"parse": _parse_budget})
    additional_environments: Mapping[str, str] | None = field(default=None, metadata={"parse": _parse_environments})
    api_key: object = field(default=UNSET_API_KEY, repr=False)
    auth_enabled: bool = field(default=False, metadata={"parse": _parse_bool})
    instance_auth_enabled: bool = field(default=True, metadata={"parse": _parse_bool})

    def __post_init__(self) -> None:
        """Check runtime selection, deadlines and maintenance options before startup."""
        validate_pool_policy(
            self.warm_pool_size, self.warm_pool_min_size, self.warm_pool_max_size,
            self.warm_pool_window_seconds, self.warm_pool_min_samples, self.warm_pool_cooldown_seconds,
        )
        validate_create_queue(self.create_queue_size, self.create_queue_timeout_seconds)
        if self.runtime != "docker":
            raise ValueError("AGENT_SANDBOX_RUNTIME only supports docker")
        if type(self.auth_enabled) is not bool:
            raise ValueError("auth_enabled must be a boolean")
        if type(self.instance_auth_enabled) is not bool:
            raise ValueError("instance_auth_enabled must be a boolean")
        for name in ("readiness_timeout", "sandbox_query_timeout"):
            seconds = getattr(self, name)
            if type(seconds) not in (float, int) or not 0 < seconds < math.inf:
                raise ValueError(f"{name} must be a positive finite number")
        validate_reaper_config(self.reaper_enabled, self.reaper_interval_seconds, self.reaper_batch_limit)
        if type(self.pending_recovery_enabled) is not bool:
            raise ValueError("pending recovery enabled must be a boolean")
        if type(self.pending_recovery_batch_limit) is not int or not 1 <= self.pending_recovery_batch_limit <= 2**63 - 1:
            raise ValueError("pending recovery batch limit must be a positive SQLite integer")

    @classmethod
    def from_env(cls) -> ControlPlaneSettings:
        """Read trusted file settings, requiring a value for every explicit budget."""
        try:
            with ENV_FILE.open(encoding="utf-8-sig") as stream:
                file_values = dotenv_values(stream=stream, interpolate=False)
        except FileNotFoundError:
            file_values = {}

        values = {}
        for option in fields(cls):
            variable = ENV_PREFIX + option.name.upper()
            if variable not in file_values:
                continue
            raw = file_values[variable] or ""
            if not raw.strip() and not option.name.startswith("budget_"):
                continue
            try:
                if option.name == "database_path":
                    values[option.name] = CONTROL_PLANE_DIR / raw.strip()
                else:
                    values[option.name] = option.metadata.get("parse", str)(raw)
            except (KeyError, TypeError, ValueError):
                raise ValueError(f"invalid {variable}") from None
        return cls(**values)
