"""Opt-in adaptive reconciliation through an isolated control plane, Docker and Python SDK."""

import asyncio
import os

import docker
import pytest

from control_plane.runtime.docker.docker_runtime import DockerRuntime
from control_plane.storage.sqlite.sqlite_store import SQLiteLifecycleStore
from control_plane.tests.fakes import create_test_app
from control_plane.tests.integration.helpers import RecordingDockerClient, _cleanup_owned, _owned_resource, _resources
from control_plane.tests.integration.test_docker_warm_pool import (
    claim_and_execute, local_control, main_container, ready_member,
)
from control_plane.tests.pool_clock import ManualPoolClock
from control_plane.tests.services.test_warm_pool import ledger
from sdk.python.agent_sandbox import APIError, SandboxClient


pytestmark = [
    pytest.mark.docker_integration, pytest.mark.anyio, pytest.mark.timeout(240),
    pytest.mark.skipif(os.getenv("RUN_DOCKER_INTEGRATION") != "1", reason="explicit Docker opt-in required"),
]


def create_default(url):
    """Submit one eligible create through its own SDK connection for foreground traffic."""
    with SandboxClient(url, timeout=30) as control:
        return control.create_sandbox().sandbox_id


def delete_default(url, sandbox_id):
    """Release the sample's own transaction and private workspace through the public route."""
    with SandboxClient(url, timeout=30) as control:
        control.get_sandbox(sandbox_id).delete(delete_workspace=True)


def execute_after_shrink(url, sandbox_id):
    """Rediscover the claimed identity and run a command after idle reconciliation finishes."""
    with SandboxClient(url, timeout=10) as control:
        assert [s.sandbox_id for s in control.list_sandboxes().items] == [sandbox_id]
        command = control.get_sandbox(sandbox_id).run(["printf", "still-claimed"])
        assert (command.exit_code, command.stdout) == (0, "still-claimed")


async def test_real_adaptive_pool_grows_claims_shrinks_and_grows_again(tmp_path, caplog):
    """Repeated load changes one worker's target while the original claimed sandbox remains usable."""
    store = SQLiteLifecycleStore(tmp_path / "adaptive.sqlite3")
    clock = ManualPoolClock(caplog)
    client = docker.from_env(timeout=5)
    created = []
    try:
        runtime = DockerRuntime(lambda: RecordingDockerClient(client, created))
        app = create_test_app(
            runtime, store=store, monotonic=clock, sandbox_query_timeout=5,
            warm_pool_min_size=0, warm_pool_max_size=1,
            warm_pool_min_samples=1, max_concurrent_creates=1, max_instances=8, reaper_enabled=False,
            create_queue_size=2, create_queue_timeout_seconds=30,
            budget_cpu_millis=3000, budget_memory_mib=640, budget_pids=192, budget_containers=4,
        )
        async with local_control(app) as url:
            service = app.state.service
            assert await store.get_pool_entries() == []
            for _ in range(2):
                sample = await asyncio.to_thread(create_default, url)
                await asyncio.to_thread(delete_default, url, sample)
                summary = await clock.close_window(service)
                assert "requests=1 hits=0 misses=1" in summary
            member, txn = await ready_member(store)
            container_id = await asyncio.to_thread(main_container, client, created, member, txn)
            await asyncio.to_thread(claim_and_execute, url, member)
            extra, extra_txn = await ready_member(store, excluding=member)
            extra_container = await asyncio.to_thread(main_container, client, created, extra, extra_txn)
            assert extra_container != container_id
            assert "requests=1 hits=1 misses=0" in await clock.close_window(service)
            for _ in range(2):
                assert "requests=0 hits=0 misses=0" in await clock.close_window(service)
            async with asyncio.timeout(45):
                while await store.get_pool_entries():
                    await asyncio.sleep(0.05)
            assert [row[:2] for row in ledger(store)] == [(member, txn)]
            extra_resources = _resources(created, extra)
            assert set(extra_resources) == {"network", "ingress", "workspace", "container", "proxy"}
            for original in extra_resources.values():
                with pytest.raises(docker.errors.NotFound):
                    await asyncio.to_thread(_owned_resource, client, original)
            assert await asyncio.to_thread(main_container, client, created, member, txn) == container_id
            await asyncio.to_thread(execute_after_shrink, url, member)

            # The active sandbox consumes half of each budget. At most one of three cold
            # requests can occupy the remaining half before the next observation window.
            for _ in range(2):
                results = await asyncio.gather(
                    *(asyncio.to_thread(create_default, url) for _ in range(3)), return_exceptions=True,
                )
                samples = [r for r in results if isinstance(r, str)]
                assert len(samples) == 1
                rejected = [r for r in results if isinstance(r, APIError)]
                assert len(rejected) == 2
                assert all((r.status_code, r.message) == (429, "sandbox resource budget exceeded") for r in rejected)
                charges = ledger(store)
                assert {row[0] for row in charges} == {member, *samples}
                assert [row[2:] for row in charges] == [(1500, 320, 96, 2)] * 2
                await asyncio.to_thread(delete_default, url, samples[0])
                assert "requests=3 hits=0 misses=3" in await clock.close_window(service)
            regrown, regrown_txn = await ready_member(store)
            assert regrown not in {member, extra} and regrown_txn not in {txn, extra_txn}
            assert await asyncio.to_thread(main_container, client, created, regrown, regrown_txn) != container_id
            decisions = [r.getMessage() for r in caplog.records if r.getMessage().startswith("warm_pool_decision ")]
            assert decisions == [
                "warm_pool_decision old_target=0 target=1 reason=sustained_misses",
                "warm_pool_decision old_target=1 target=0 reason=idle",
                "warm_pool_decision old_target=0 target=1 reason=sustained_misses",
            ]
            assert any(record.getMessage().startswith("create_queued ") for record in caplog.records)
    finally:
        try:
            await asyncio.to_thread(_cleanup_owned, client, created)
        finally:
            client.close()
