"""Confirm one pending sandbox while the HTTP control plane is stopped."""

import argparse
import asyncio
import json
import signal
from dataclasses import asdict
from typing import NoReturn

from control_plane.config.settings import ControlPlaneSettings
from control_plane.domain.errors import SandboxNotFound
from control_plane.domain.maintenance import SandboxPendingRecoveryItem
from control_plane.runtime.docker.docker_runtime import DockerRuntime
from control_plane.services.sandbox_queries import require_sandbox_id
from control_plane.services.sandbox_service import SandboxService
from control_plane.storage.sqlite.run_lock import LifecycleRunLockBusy, LifecycleRunLockError, SQLiteRunLock
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore


class _ArgumentParser(argparse.ArgumentParser):
    """Show expected syntax without echoing arbitrary invalid inputs."""

    def error(self, _message: str) -> NoReturn:
        """Report a fixed usage error and exit with code 2."""
        super().error("provide exactly one --sandbox-id (sbx_ followed by 32 lowercase hex digits)")


async def _recover_pending(sandbox_id: str) -> SandboxPendingRecoveryItem:
    """Recover the validated ID under the same lock as the application lifespan."""
    try:
        settings = ControlPlaneSettings.from_env()
        store = SQLiteLifecycleStore(settings.database_path)
        lock = SQLiteRunLock(store.database_path)
        lock.acquire()
        try:
            runtime = DockerRuntime(additional_environments=settings.additional_environments)
            # The first ordinary Store lookup verifies the existing schema without initialization.
            return await SandboxService(runtime, store).recover_pending(sandbox_id)
        finally:
            lock.release()
    except LifecycleRunLockBusy:
        reason = "control_plane_busy"
    except LifecycleRunLockError:
        reason = "control_plane_lock_failed"
    except (OSError, TypeError, ValueError):
        reason = "control_plane_configuration_invalid"
    except Exception:  # noqa: BLE001
        reason = "sandbox_recovery_failed"
    return SandboxPendingRecoveryItem(sandbox_id, "failed", reason)


async def _run_interruptible(sandbox_id: str) -> SandboxPendingRecoveryItem:
    """Forward each Ctrl-C to the waiter so started work still owns the run lock."""
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()

    def interrupt(_signum, _frame) -> None:
        """Schedule cooperative cancellation, including on repeated interrupts."""
        loop.call_soon_threadsafe(task.cancel)

    previous = signal.signal(signal.SIGINT, interrupt)
    try:
        return await _recover_pending(sandbox_id)
    except asyncio.CancelledError:
        return SandboxPendingRecoveryItem(sandbox_id, "failed", "pending_recovery_interrupted")
    finally:
        signal.signal(signal.SIGINT, previous)


def main(argv: list[str] | None = None) -> int:
    """Validate arguments before loading settings, then print one sanitized JSON result."""
    parser = _ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--sandbox-id", metavar="ID", required=True, action="append", help="pending sandbox to recover")
    args = parser.parse_args(argv)
    if len(args.sandbox_id) != 1:
        parser.error("multiple sandbox IDs")
    sandbox_id, = args.sandbox_id
    try:
        require_sandbox_id(sandbox_id)
    except SandboxNotFound:
        parser.error("invalid sandbox ID")

    try:
        result = asyncio.run(_run_interruptible(sandbox_id))
    except KeyboardInterrupt:
        result = SandboxPendingRecoveryItem(sandbox_id, "failed", "pending_recovery_interrupted")
    print(json.dumps(asdict(result)))
    return 0 if result.outcome == "recovered" else 1


if __name__ == "__main__":
    raise SystemExit(main())
