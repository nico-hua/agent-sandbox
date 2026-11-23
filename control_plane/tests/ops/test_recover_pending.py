"""Run the offline recovery command against isolated SQLite and Runtime observations."""

import asyncio
import hashlib
import json
import signal
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

import control_plane.config.settings as configuration
import control_plane.ops.recover_pending as command
import control_plane.services.sandbox_service as service_module
from control_plane.domain.endpoint import SandboxAccessCredential, SandboxEndpoint
from control_plane.domain.maintenance import SandboxPendingRecoveryItem, SandboxResourceInspection
from control_plane.domain.sandbox import SandboxQueryResult
from control_plane.storage.sqlite.run_lock import LifecycleRunLockBusy, SQLiteRunLock
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import (
    RECOVERY_NOW as NOW,
    RecoveryRuntime,
    RecoveryStore,
    add_pending,
    create_test_app,
)
from control_plane.tests.storage.fakes import TOKEN, WORKSPACE_ID, binding, lifecycle, workspace


SANDBOX_ID = f"sbx_{1:032x}"


@pytest.fixture
def offline(tmp_path, monkeypatch):
    """Use the real .env reader and a thread-gated Store at an isolated path."""
    database = tmp_path / "offline.sqlite3"
    env_file = tmp_path / "settings.env"
    env_file.write_text(f"AGENT_SANDBOX_DATABASE_PATH={database}\n", encoding="utf-8")
    monkeypatch.setattr(configuration, "ENV_FILE", env_file)
    monkeypatch.setattr(service_module, "_utc_now", lambda: NOW)
    store, runtime = RecoveryStore(database), RecoveryRuntime()
    store_factory = Mock(return_value=store)
    runtime_factory = Mock(return_value=runtime)
    monkeypatch.setattr(command, "SQLiteLifecycleStore", store_factory)
    monkeypatch.setattr(command, "DockerRuntime", runtime_factory)
    return store, runtime, store_factory, runtime_factory


@pytest.mark.anyio
async def test_recover_one_preserves_original_entry_credential_and_workspace(offline):
    """Confirm just the selected row and use its old resources after control-plane startup."""
    store, runtime, store_factory, _ = offline
    await store.initialize()
    # Place an unrelated row first in pending batch order.
    other = await add_pending(store, runtime, 2, offset_us=-1)
    await store.create_workspace(workspace())
    available = await store.confirm_workspace(WORKSPACE_ID, TOKEN, expected_version=0)
    record = replace(lifecycle(SANDBOX_ID), created_at=NOW, expires_at=NOW + timedelta(minutes=30))
    original_binding = binding(record)
    credential = SandboxAccessCredential(record.sandbox_id, record.transaction_id, "a" * 43)
    await store.create_with_workspace(
        record, original_binding, expected_workspace_version=available.version, credential=credential,
    )
    occupied = await store.get_workspace(WORKSPACE_ID)
    observed = SandboxQueryResult(
        record.sandbox_id, "ready", "health_check_passed", "Agent health check passed",
        record.created_at, record.expires_at, record.transaction_id, WORKSPACE_ID, original_binding,
    )
    endpoint = SandboxEndpoint(
        record.sandbox_id, "http://127.0.0.1:49153", auth_required=True,
        transaction_id=record.transaction_id, created_at=record.created_at, auth_version="1",
        credential_digest=hashlib.sha256(credential.access_token.encode("ascii")).hexdigest(),
    )
    runtime.inspect_resources = AsyncMock(return_value=SandboxResourceInspection(SANDBOX_ID, "all_present", "resources_present"))
    runtime.get = AsyncMock(return_value=observed)
    runtime.get_endpoint = AsyncMock(return_value=endpoint)
    runtime.inspect_workspace = AsyncMock()
    store.list_pending = AsyncMock(side_effect=AssertionError("single recovery must not list pending records"))

    result = await command._recover_pending(SANDBOX_ID)
    assert result == SandboxPendingRecoveryItem(SANDBOX_ID, "recovered", "recovered")
    store_factory.assert_called_once_with(store.database_path)
    assert await store.get(SANDBOX_ID) == replace(record, management_state="active", version=1)
    assert await store.get(other.sandbox_id) == other
    assert await store.get_credential(SANDBOX_ID, record.transaction_id) == credential
    assert await store.get_workspace_binding(SANDBOX_ID, record.transaction_id) == original_binding
    assert await store.get_workspace(WORKSPACE_ID) == occupied
    assert (await command._recover_pending(SANDBOX_ID)) == SandboxPendingRecoveryItem(
        SANDBOX_ID, "skipped", "sandbox_not_pending",
    )
    assert (await store.get(SANDBOX_ID)).version == 1
    store.list_pending.assert_not_awaited()
    assert runtime.specs == runtime.deletions == runtime.transitions == []
    runtime.inspect_resources.assert_awaited_once_with(
        SANDBOX_ID, expected_transaction_id=record.transaction_id, expected_workspace=original_binding,
    )
    runtime.get.assert_awaited_once_with(SANDBOX_ID)
    runtime.get_endpoint.assert_awaited_once_with(SANDBOX_ID)

    reopened = SQLiteLifecycleStore(store.database_path)
    app = create_test_app(runtime, store=reopened, reaper_enabled=False)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            sandbox = await client.get(f"/v1/sandboxes/{SANDBOX_ID}")
            entry = await client.get(f"/v1/sandboxes/{SANDBOX_ID}/endpoint")
            persisted_workspace = await client.get(f"/v1/workspaces/{WORKSPACE_ID}")
    assert sandbox.status_code == entry.status_code == persisted_workspace.status_code == 200
    assert sandbox.json()["data"]["workspace_id"] == WORKSPACE_ID
    assert entry.json()["data"]["url"] == endpoint.url
    assert entry.json()["data"]["access_token"] == credential.access_token
    assert persisted_workspace.json()["data"]["sandbox_id"] == SANDBOX_ID


@pytest.mark.anyio
async def test_running_control_plane_prevents_record_and_docker_reads(offline):
    """An already-running application owns the same nonblocking database lock."""
    store, runtime, _, runtime_factory = offline
    store.get = AsyncMock(side_effect=AssertionError("locked database read"))
    app = create_test_app(runtime, store=store, reaper_enabled=False)
    async with app.router.lifespan_context(app):
        result = await asyncio.wait_for(command._recover_pending(SANDBOX_ID), timeout=2)
    assert result == SandboxPendingRecoveryItem(SANDBOX_ID, "failed", "control_plane_busy")
    store.get.assert_not_awaited()
    runtime_factory.assert_not_called()
    assert runtime.calls == []


@pytest.mark.anyio
@pytest.mark.parametrize("kind", ["missing", "empty", "old_version", "wrong_ddl"])
async def test_recovery_does_not_create_or_upgrade_database(offline, kind):
    """The existing Store read path requires a complete schema and leaves invalid files intact."""
    store, runtime, _, _ = offline
    database = store.database_path
    if kind == "empty":
        database.touch()
    elif kind in {"old_version", "wrong_ddl"}:
        with closing(sqlite3.connect(database)) as connection:
            connection.execute(f"PRAGMA user_version = {6 if kind == 'old_version' else 7}")
    before = database.read_bytes() if database.exists() else None
    store.initialize = AsyncMock(side_effect=AssertionError("unexpected database initialization"))

    result = await command._recover_pending(SANDBOX_ID)
    assert result == SandboxPendingRecoveryItem(SANDBOX_ID, "failed", "sandbox_metadata_unavailable")
    assert (database.read_bytes() if database.exists() else None) == before
    store.initialize.assert_not_awaited()
    assert runtime.calls == []


@pytest.mark.anyio
@pytest.mark.parametrize("mode,reason", [
    ("absent", "sandbox_not_found"), ("active", "sandbox_not_pending"),
    ("deleting", "sandbox_not_pending"), ("expired", "sandbox_expired"),
    ("partial", "resources_partial"), ("not_found", "resources_not_found"),
    ("conflict", "resource_ownership_conflict"), ("not_ready", "sandbox_not_ready"),
])
async def test_unrecoverable_target_keeps_record_and_runtime_unchanged(offline, mode, reason):
    """Report distinct ineligibility without writing metadata or changing Docker."""
    store, runtime, _, _ = offline
    await store.initialize()
    if mode != "absent":
        await add_pending(store, runtime, expires_at=NOW if mode == "expired" else None)
    if mode == "active":
        await store.activate(SANDBOX_ID, runtime.records[SANDBOX_ID].transaction_id, expected_version=0)
    if mode == "deleting":
        await store.mark_deleting(SANDBOX_ID, runtime.records[SANDBOX_ID].transaction_id, expected_version=0)
    if mode in {"partial", "not_found", "conflict"}:
        runtime.classification = mode
    if mode == "not_ready":
        runtime.status = "starting"
    before = await store.get(SANDBOX_ID)
    result = await command._recover_pending(SANDBOX_ID)

    assert result == SandboxPendingRecoveryItem(SANDBOX_ID, "skipped", reason)
    assert await store.get(SANDBOX_ID) == before
    assert runtime.specs == runtime.deletions == runtime.transitions == []
    if mode in {"absent", "active", "deleting"}:
        assert runtime.calls == []


@pytest.mark.anyio
async def test_recovery_honors_cas_if_a_concurrent_writer_wins(offline):
    """A stale version is skipped, even when it changes after the final reread."""
    store, runtime, _, _ = offline
    await store.initialize()
    record = await add_pending(store, runtime)
    other = SQLiteLifecycleStore(store.database_path)

    async def activate_elsewhere():
        """Commit the original record first on an independent connection."""
        await other.activate(record.sandbox_id, record.transaction_id, expected_version=0)

    store.before_activate = activate_elsewhere
    result = await command._recover_pending(record.sandbox_id)

    assert result == SandboxPendingRecoveryItem(record.sandbox_id, "skipped", "pending_record_changed")
    assert await store.get(record.sandbox_id) == replace(record, management_state="active", version=1)


@pytest.mark.anyio
async def test_lost_commit_acknowledgement_reports_uncertainty(offline):
    """An unacknowledged activation may still have committed its one version increment."""
    store, runtime, _, _ = offline
    await store.initialize()
    record = await add_pending(store, runtime)
    store.fail_after_commit = True

    result = await command._recover_pending(record.sandbox_id)
    assert result == SandboxPendingRecoveryItem(record.sandbox_id, "failed", "pending_activation_uncertain")
    assert await store.get(record.sandbox_id) == replace(record, management_state="active", version=1)


@pytest.mark.anyio
@pytest.mark.parametrize("via_sigint", [False, True])
async def test_cancelled_recovery_holds_lock_until_activation_settles(offline, via_sigint):
    """Repeated cancellation cannot release the run lock while SQLite owns the commit."""
    store, runtime, _, _ = offline
    await store.initialize()
    record = await add_pending(store, runtime)
    store.block_activation = True
    contender = SQLiteRunLock(store.database_path)
    previous_handler = signal.getsignal(signal.SIGINT)
    recover = command._run_interruptible if via_sigint else command._recover_pending
    task = asyncio.create_task(recover(record.sandbox_id))
    try:
        assert await asyncio.to_thread(store.entered.wait, 3)
        for _ in range(2):
            if via_sigint:
                handler = signal.getsignal(signal.SIGINT)
                assert callable(handler) and handler is not previous_handler
                handler(signal.SIGINT, None)
            else:
                task.cancel()
            await asyncio.sleep(0)
        assert not task.done() and not store.finished.is_set()
        with pytest.raises(LifecycleRunLockBusy):
            contender.acquire()
        store.release.set()
        if via_sigint:
            assert await task == SandboxPendingRecoveryItem(record.sandbox_id, "failed", "pending_recovery_interrupted")
            assert signal.getsignal(signal.SIGINT) is previous_handler
        else:
            with pytest.raises(asyncio.CancelledError):
                await task
        assert store.finished.is_set()
        contender.acquire()
        assert await store.get(record.sandbox_id) == replace(record, management_state="active", version=1)
    finally:
        store.release.set()
        await asyncio.gather(task, return_exceptions=True)
        contender.release()


@pytest.mark.parametrize("args", [
    [], ["--sandbox-id", "secret-invalid-id"], ["--wrong", "secret-invalid-id"],
    ["--sandbox-id", SANDBOX_ID, "--sandbox-id", "sbx_" + "a" * 32],
])
def test_invalid_cli_arguments_never_access_configuration(args, monkeypatch, capsys):
    """Reject malformed invocation before touching .env or backend configuration."""
    load_settings = Mock(side_effect=AssertionError("unexpected settings read"))
    monkeypatch.setattr(command.ControlPlaneSettings, "from_env", load_settings)
    with pytest.raises(SystemExit) as error:
        command.main(args)
    assert error.value.code == 2
    stdout, stderr = capsys.readouterr()
    assert stdout == "" and "--sandbox-id" in stderr and "secret-invalid-id" not in stderr
    load_settings.assert_not_called()


@pytest.mark.parametrize("outcome,reason,code", [
    ("recovered", "recovered", 0), ("skipped", "sandbox_not_pending", 1),
    ("failed", "pending_activation_uncertain", 1),
])
def test_cli_writes_exact_json_result_and_exit_code(outcome, reason, code, monkeypatch, capsys):
    """The command prints a single public result and distinguishes confirmed recovery."""
    recover = AsyncMock(return_value=SandboxPendingRecoveryItem(SANDBOX_ID, outcome, reason))
    monkeypatch.setattr(command, "_recover_pending", recover)
    assert command.main(["--sandbox-id", SANDBOX_ID]) == code
    stdout, stderr = capsys.readouterr()
    assert json.loads(stdout) == {"sandbox_id": SANDBOX_ID, "outcome": outcome, "reason": reason}
    assert stderr == ""
    recover.assert_awaited_once_with(SANDBOX_ID)
