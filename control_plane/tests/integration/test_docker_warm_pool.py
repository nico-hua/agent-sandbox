"""Explicit Docker/SDK exercise of a freshly built fixed-capacity pool."""

import asyncio
import os
import socket
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta

import docker
import pytest
import uvicorn

from control_plane.runtime.docker.docker_runtime import DockerRuntime
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import create_test_app
from control_plane.tests.integration.helpers import RecordingDockerClient, _cleanup_owned, _owned_resource
from sdk.python.agent_sandbox import SandboxClient


pytestmark = [
    pytest.mark.docker_integration, pytest.mark.anyio, pytest.mark.timeout(180),
    pytest.mark.skipif(os.getenv("RUN_DOCKER_INTEGRATION") != "1", reason="explicit Docker opt-in required"),
]


@asynccontextmanager
async def local_control(app):
    """Serve the real public ASGI routes on a kernel-allocated loopback port, including lifespan."""
    with closing(socket.socket()) as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, log_level="error", access_log=False))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(10):
                while not server.started:
                    if task.done():
                        await task
                        pytest.fail("test control plane exited before listening")
                    await asyncio.sleep(0.02)
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            await task


async def ready_member(store, *, excluding=None):
    """Find the single persisted ready pool identity without querying via a user endpoint."""
    async with asyncio.timeout(60):
        while True:
            rows = await store.get_pool_entries()
            for sandbox_id, transaction_id, state in rows:
                if state == "ready" and sandbox_id != excluding:
                    return sandbox_id, transaction_id
            await asyncio.sleep(0.1)


def claim_and_execute(url, original_id):
    """Use the existing SDK's HTTP paths to claim, refresh, discover credentials and execute."""
    with SandboxClient(url, timeout=10) as control:
        assert control.list_sandboxes().items == ()
        started = datetime.now(UTC)
        sandbox = control.create_sandbox(environment="basic", ttl_seconds=120, network={"allow_domains": []})
        returned = datetime.now(UTC)
        assert sandbox.sandbox_id == original_id
        info = sandbox.info
        assert started <= info.created_at <= returned
        assert info.expires_at == info.created_at + timedelta(seconds=120)
        assert sandbox.refresh().created_at == info.created_at
        assert sandbox.get_connection().auth_required
        command = sandbox.run(["printf", "warm-sdk-ok"])
        assert (command.exit_code, command.stdout) == (0, "warm-sdk-ok")
        return info.created_at


def main_container(client, created, sandbox_id, transaction_id):
    """Return the recorded main container after verifying its exact ID and full ownership labels."""
    record, = [
        item for item in created if item.kind == "container"
        and item.labels["io.agent-sandbox.sandbox-id"] == sandbox_id
        and item.labels["io.agent-sandbox.transaction-id"] == transaction_id
    ]
    return _owned_resource(client, record).id


async def test_real_warm_pool_claim_keeps_container_executes_and_refills(tmp_path):
    """The SDK receives the original physical container, a full lease and a fresh replacement."""
    client = docker.from_env(timeout=5)
    created = []
    store = SQLiteLifecycleStore(tmp_path / "warm-pool.sqlite3")
    runtime = DockerRuntime(lambda: RecordingDockerClient(client, created))
    app = create_test_app(runtime, store=store, warm_pool_size=1, max_instances=2,
                          budget_containers=4, reaper_enabled=False)
    try:
        async with local_control(app) as url:
            sandbox_id, transaction_id = await ready_member(store)
            physical_start = (await store.get(sandbox_id)).created_at
            container_id = await asyncio.to_thread(main_container, client, created, sandbox_id, transaction_id)
            claim_time = await asyncio.to_thread(claim_and_execute, url, sandbox_id)
            assert claim_time > physical_start
            assert await asyncio.to_thread(main_container, client, created, sandbox_id, transaction_id) == container_id
            refill_id, refill_txn = await ready_member(store, excluding=sandbox_id)
            assert refill_txn != transaction_id
            assert await asyncio.to_thread(main_container, client, created, refill_id, refill_txn) != container_id

            def delete_claimed():
                """Verify pool privacy after refill and delete only the SDK-owned instance."""
                with SandboxClient(url) as control:
                    assert [row.sandbox_id for row in control.list_sandboxes().items] == [sandbox_id]
                    control.get_sandbox(sandbox_id).delete(delete_workspace=True)

            await asyncio.to_thread(delete_claimed)
            assert await store.get(sandbox_id) is None
            assert await store.get_pool_entries() == [(refill_id, refill_txn, "ready")]
    finally:
        try:
            await asyncio.to_thread(_cleanup_owned, client, created)
        finally:
            client.close()
