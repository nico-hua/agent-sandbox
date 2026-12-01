"""Verify trusted Docker settings and side-effect-free application assembly."""

import os
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from control_plane.app import create_app
from control_plane.config import settings as config
from control_plane.runtime.docker.docker_runtime import DockerRuntime
from control_plane.tests.http_assertions import assert_failure


@pytest.mark.anyio
async def test_dotenv_controls_docker_assembly_and_authentication(monkeypatch, tmp_path):
    """Read a trusted file before assembling the runtime, middleware and temporary store."""
    env_file = tmp_path / ".env"
    database_path = tmp_path / "dotenv.sqlite3"
    env_file.write_text(
        "# 控制面配置\n"
        "AGENT_SANDBOX_RUNTIME=docker\n"
        "AGENT_SANDBOX_AUTH_ENABLED=true\n"
        "AGENT_SANDBOX_API_KEY=dotenv-test-key\n"
        "AGENT_SANDBOX_REAPER_ENABLED=false\n"
        f'AGENT_SANDBOX_DATABASE_PATH="{database_path.as_posix()}"\n'
        'AGENT_SANDBOX_ADDITIONAL_ENVIRONMENTS=\'{"tools": "agent-sandbox-tools:dev"}\'\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(config, "ENV_FILE", env_file, raising=False)
    app = create_app()
    assert isinstance(app.state.runtime, DockerRuntime)
    assert app.state.runtime.environment_images["tools"] == "agent-sandbox-tools:dev"
    assert app.state.lifecycle_store.database_path == database_path
    assert os.environ.get("AGENT_SANDBOX_API_KEY") != "dotenv-test-key"
    async with app.router.lifespan_context(app):
        assert app.state.reaper_task is None
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            assert (await client.get("/unknown")).status_code == 401
            headers = {"Authorization": "Bearer dotenv-test-key"}
            assert (await client.get("/unknown", headers=headers)).status_code == 404


@pytest.mark.anyio
async def test_factory_uses_dotenv_only_and_defaults_to_anonymous(monkeypatch, tmp_path):
    """A blank file uses Docker and anonymous routing despite ambient process settings."""
    env_file = tmp_path / ".env"
    env_file.write_text("AGENT_SANDBOX_AUTH_ENABLED=\n", encoding="utf-8")
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    monkeypatch.setenv("AGENT_SANDBOX_RUNTIME", "k8s")
    monkeypatch.setenv("AGENT_SANDBOX_AUTH_ENABLED", "true")
    app = create_app()
    assert isinstance(app.state.runtime, DockerRuntime)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        assert (await client.get("/unknown")).status_code == 404


def test_factory_requires_no_python_options():
    """Keep configuration and dependency construction inside the public factory."""
    with pytest.raises(TypeError):
        create_app(reaper_enabled=False)


@pytest.mark.parametrize("value, expected", [("", 0), ("0", 0), ("1", 1), ("1024", 1024)])
def test_warm_pool_size_from_trusted_env(monkeypatch, tmp_path, value, expected):
    """Read the fixed pool target at assembly and allow explicitly disabling it."""
    env_file = tmp_path / ".env"
    env_file.write_text(f"AGENT_SANDBOX_WARM_POOL_SIZE={value}\n", encoding="utf-8")
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    assert config.ControlPlaneSettings.from_env().warm_pool_size == expected


@pytest.mark.parametrize("value", [-1, 1025, True, "1", 1.5])
def test_invalid_warm_pool_size(value):
    """Reject invalid pool bounds and implicit integer conversions."""
    with pytest.raises(ValueError, match="warm_pool_size"):
        config.ControlPlaneSettings(warm_pool_size=value)


def test_dotenv_rejects_unavailable_runtime(monkeypatch, tmp_path):
    """Reject an unsupported runtime choice before attempting to use Docker."""
    env_file = tmp_path / ".env"
    env_file.write_text("AGENT_SANDBOX_RUNTIME=k8s\n", encoding="utf-8")
    monkeypatch.setattr(config, "ENV_FILE", env_file, raising=False)
    with pytest.raises(ValueError, match="only supports docker"):
        create_app()


def test_dotenv_defaults_and_types(monkeypatch, tmp_path):
    """Parse file settings and apply defaults without consulting the process environment."""
    env_file = tmp_path / ".env"
    env_file.write_text(
        "AGENT_SANDBOX_RUNTIME=\n"
        'AGENT_SANDBOX_DATABASE_PATH="data with spaces/store.sqlite3"\n'
        "AGENT_SANDBOX_READINESS_TIMEOUT=2.5\n"
        "AGENT_SANDBOX_SANDBOX_QUERY_TIMEOUT=3.5\n"
        "AGENT_SANDBOX_REAPER_INTERVAL_SECONDS=30\n"
        "AGENT_SANDBOX_REAPER_BATCH_LIMIT=20\n"
        "AGENT_SANDBOX_PENDING_RECOVERY_ENABLED=TRUE\n"
        "AGENT_SANDBOX_PENDING_RECOVERY_BATCH_LIMIT=15\n"
        "AGENT_SANDBOX_MAX_CONCURRENT_CREATES=4\n"
        "AGENT_SANDBOX_MAX_INSTANCES=35\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("AGENT_SANDBOX_MAX_INSTANCES", "45")
    monkeypatch.setenv("AGENT_SANDBOX_MAX_CONCURRENT_CREATES", " ")
    settings = config.ControlPlaneSettings.from_env()
    assert settings.runtime == "docker"
    assert settings.database_path == config.CONTROL_PLANE_DIR / "data with spaces" / "store.sqlite3"
    assert settings.readiness_timeout == 2.5
    assert settings.sandbox_query_timeout == 3.5
    assert settings.reaper_interval_seconds == 30.0
    assert settings.reaper_batch_limit == 20
    assert settings.pending_recovery_enabled is True
    assert settings.pending_recovery_batch_limit == 15
    assert settings.max_concurrent_creates == 4
    assert settings.max_instances == 35


@pytest.mark.parametrize("variable,value", [
    ("AUTH_ENABLED", "maybe"), ("INSTANCE_AUTH_ENABLED", "0"), ("MAX_INSTANCES", "7.5"),
    ("ADDITIONAL_ENVIRONMENTS", "[]"), ("ADDITIONAL_ENVIRONMENTS", "invalid-json"),
])
def test_invalid_dotenv_values_report_field_without_echoing_input(monkeypatch, tmp_path, variable, value):
    """Malformed typed values produce a fixed error identifying the setting."""
    name = f"AGENT_SANDBOX_{variable}"
    env_file = tmp_path / ".env"
    env_file.write_text(f"{name}={value}\n", encoding="utf-8")
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    with pytest.raises(ValueError, match=f"^invalid {name}$"):
        config.ControlPlaneSettings.from_env()


def test_database_path_is_loaded_once_and_blank_uses_default(monkeypatch, tmp_path):
    """An existing app keeps its database path across later file edits."""
    env_file = tmp_path / ".env"
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    assert create_app().state.lifecycle_store.database_path == config.DEFAULT_DATABASE_PATH
    configured = tmp_path / "configured.sqlite3"
    env_file.write_text(f'AGENT_SANDBOX_DATABASE_PATH="{configured.as_posix()}"\n', encoding="utf-8")
    app = create_app()
    env_file.write_text("AGENT_SANDBOX_DATABASE_PATH=\n", encoding="utf-8")
    assert app.state.lifecycle_store.database_path == configured
    assert create_app().state.lifecycle_store.database_path == config.DEFAULT_DATABASE_PATH
    assert not configured.exists()


def test_fresh_import_with_configuration_defers_all_external_state(tmp_path, isolated_subprocess_startup):
    """The public module's eagerly assembled app must remain inert."""
    database = tmp_path / "absent" / "lifecycle.sqlite3"
    (tmp_path / ".env").write_text(
        f'AGENT_SANDBOX_DATABASE_PATH="{database.as_posix()}"\n', encoding="utf-8",
    )
    script = '''
from pathlib import Path
import asyncio
import sqlite3
import subprocess
import sys
import docker
def forbidden(*args, **kwargs):
    """Reject filesystem/client/process side effects during configured module import."""
    raise AssertionError("unexpected assembly I/O")
original_open = Path.open
database_directory = Path(sys.argv[1]).parent
def guarded_open(path, *args, **kwargs):
    """Allow dependency metadata reads while guarding the application's storage path."""
    if path.is_relative_to(database_directory):
        forbidden()
    return original_open(path, *args, **kwargs)
Path.open = guarded_open
sqlite3.connect = forbidden
docker.from_env = forbidden
subprocess.Popen = forbidden
from control_plane.app import app
from control_plane.runtime.docker.docker_runtime import DockerRuntime
assert isinstance(app.state.runtime, DockerRuntime)
assert app.state.reaper_task is None
assert app.state.lifecycle_store.database_path == Path(sys.argv[1])
'''
    result = subprocess.run([sys.executable, "-c", isolated_subprocess_startup + script, str(database)],
                            cwd=Path(__file__).resolve().parents[3], capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stderr
    assert not (tmp_path / "absent").exists()


@pytest.mark.parametrize("raw,enabled", [("", True), ("TRUE", True), ("false", False)])
def test_instance_auth_uses_trusted_dotenv_only(monkeypatch, tmp_path, raw, enabled):
    """Only an explicit file setting may disable authentication for new instances."""
    env_file = tmp_path / ".env"
    env_file.write_text(f"AGENT_SANDBOX_INSTANCE_AUTH_ENABLED={raw}\n", encoding="utf-8")
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    monkeypatch.setenv("AGENT_SANDBOX_INSTANCE_AUTH_ENABLED", "false")
    assert config.ControlPlaneSettings.from_env().instance_auth_enabled is enabled


@pytest.mark.parametrize("dimension", ["cpu_millis", "memory_mib", "pids", "containers"])
def test_resource_budget_dimensions_are_independently_optional(monkeypatch, tmp_path, dimension):
    """Each enabled budget comes from its own setting while the others remain unlimited."""
    env_file = tmp_path / ".env"
    env_file.write_text(f"AGENT_SANDBOX_BUDGET_{dimension.upper()}=123\n", encoding="utf-8")
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    settings = config.ControlPlaneSettings.from_env()
    for name in ("cpu_millis", "memory_mib", "pids", "containers"):
        assert getattr(settings, f"budget_{name}") == (123 if name == dimension else None)


@pytest.mark.parametrize("value", ["", " ", "0", "-1", "2.5", "abc", "true", "1_0", None])
def test_invalid_resource_budget_prevents_assembly(monkeypatch, tmp_path, value):
    """Even a bare or empty budget setting is explicit and must be rejected."""
    variable = "AGENT_SANDBOX_BUDGET_MEMORY_MIB"
    env_file = tmp_path / ".env"
    env_file.write_text(variable if value is None else f"{variable}={value}", encoding="utf-8")
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    with pytest.raises(ValueError, match=f"^invalid {variable}$"):
        config.ControlPlaneSettings.from_env()


@pytest.mark.anyio
async def test_configured_container_budget_rejects_before_docker(monkeypatch, tmp_path):
    """The public factory passes trusted budgets through to admission on the HTTP path."""
    env_file = tmp_path / ".env"
    env_file.write_text(
        f"AGENT_SANDBOX_DATABASE_PATH={tmp_path / 'lifecycle.sqlite3'}\n"
        "AGENT_SANDBOX_REAPER_ENABLED=false\n"
        "AGENT_SANDBOX_BUDGET_CONTAINERS=1\n", encoding="utf-8",
    )
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    app = create_app()

    async def forbidden_create(spec):
        """A rejected request cannot reach the Docker adapter."""
        pytest.fail("Runtime.create called for an over-budget request")

    monkeypatch.setattr(app.state.runtime, "create", forbidden_create)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            response = await client.post("/v1/sandboxes")
    assert response.status_code == 429
    assert_failure(response, "sandbox resource budget exceeded")


def test_adaptive_pool_create_queue_dotenv(monkeypatch, tmp_path):
    """Read paired adaptive bounds and the bounded queue independently of the fixed target."""
    env_file = tmp_path / ".env"
    env_file.write_text(
        "AGENT_SANDBOX_WARM_POOL_MIN_SIZE=0\nAGENT_SANDBOX_WARM_POOL_MAX_SIZE=4\n"
        "AGENT_SANDBOX_CREATE_QUEUE_SIZE=3\nAGENT_SANDBOX_CREATE_QUEUE_TIMEOUT_SECONDS=2.5\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(config, "ENV_FILE", env_file)
    settings = config.ControlPlaneSettings.from_env()
    assert (settings.warm_pool_min_size, settings.warm_pool_max_size) == (0, 4)
    assert (settings.create_queue_size, settings.create_queue_timeout_seconds) == (3, 2.5)
    assert (settings.warm_pool_window_seconds, settings.warm_pool_min_samples,
            settings.warm_pool_cooldown_seconds) == (30, 3, 60)


@pytest.mark.parametrize("options", [
    {"warm_pool_min_size": 0}, {"warm_pool_max_size": 2},
    {"warm_pool_min_size": 2, "warm_pool_max_size": 1},
    {"warm_pool_min_size": 0, "warm_pool_max_size": 1025},
    {"warm_pool_window_seconds": float("nan")}, {"warm_pool_min_samples": True},
    {"warm_pool_cooldown_seconds": -1}, {"create_queue_size": -1},
    {"create_queue_size": True}, {"create_queue_timeout_seconds": float("inf")},
    {"create_queue_timeout_seconds": 0},
])
def test_adaptive_pool_create_queue_invalid_configuration(options):
    """Reject ambiguous bounds, invalid durations and noninteger count settings at startup."""
    with pytest.raises(ValueError):
        config.ControlPlaneSettings(**options)
