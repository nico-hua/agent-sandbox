"""Prepare authenticated private sandboxes under a single database owner's lifespan."""

import asyncio
import logging
from collections.abc import Awaitable, Callable

from control_plane.common.async_tasks import settle_task
from control_plane.domain.errors import (
    SandboxAgentUnavailable,
    SandboxEndpointUnavailable,
    SandboxMetadataConflict,
    SandboxNotReady,
)
from control_plane.domain.sandbox import (
    WARM_POOL_READY_MAX_AGE_SECONDS,
    SandboxLifecycleRecord,
)
from control_plane.runtime.base_runtime import AgentHealthProbe, SandboxRuntime
from control_plane.services.endpoint_access import verified_endpoint_token
from control_plane.services.pool_policy import PoolPolicy
from control_plane.services.sandbox_lifecycle import mark_deleting, remove_metadata
from control_plane.services.sandbox_queries import identities_match
from control_plane.storage.base import LifecycleStore

_LOG = logging.getLogger(__name__)
_MIN_BACKOFF = 0.5
_MAX_BACKOFF = 30.0
_READY_TIMEOUT = 20.0
_READY_INTERVAL = 0.25
_REFRESH_INTERVAL = WARM_POOL_READY_MAX_AGE_SECONDS / 2


class WarmPool:
    """Serialize preparation, readiness confirmation and cleanup of undistributed instances."""

    def __init__(
        self, store: LifecycleStore, runtime: SandboxRuntime, agent_probe: AgentHealthProbe | None,
        policy: PoolPolicy, prepare: Callable[[], Awaitable[bool]], *,
        has_headroom: Callable[[int], Awaitable[bool | None]], on_ready: Callable[[], None],
    ) -> None:
        """Keep lazy dependencies; the owning application starts the worker under its RunLock."""
        self._store = store
        self._runtime = runtime
        self._probe = agent_probe
        self._policy = policy
        self._prepare = prepare
        self._has_headroom = has_headroom
        self._on_ready = on_ready
        self._wake = asyncio.Event()
        self._stopping = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Invalidate prior readiness before allowing claims; defer Docker work until after startup."""
        if self._task is not None:
            raise RuntimeError("warm pool is already running")
        await settle_task(asyncio.create_task(self._store.reset_pool_ready()), propagate_cancellation=True)
        if not self._policy.enabled:
            entries = await settle_task(
                asyncio.create_task(self._store.get_pool_entries()), propagate_cancellation=True,
            )
            if not entries:
                return
        self._wake = asyncio.Event()
        self._stopping = asyncio.Event()
        self._task = asyncio.create_task(self._run(), name="sandbox-warm-pool")

    async def stop(self) -> None:
        """Wake all waits, finish the current operation, and leave durable state for restart."""
        self._stopping.set()
        self.wake()
        if self._task is not None:
            try:
                await settle_task(self._task, propagate_cancellation=True)
            finally:
                self._task = None

    def wake(self) -> None:
        """Notify the single background worker after a successful handoff."""
        self._wake.set()

    async def _run(self) -> None:
        """Replenish on claim, with bounded exponential backoff for admission and preparation failures."""
        backoff = _MIN_BACKOFF
        loop = asyncio.get_running_loop()
        next_refresh = loop.time() + _REFRESH_INTERVAL
        while not self._stopping.is_set():
            self._wake.clear()
            refresh = loop.time() >= next_refresh
            if refresh:
                next_refresh = loop.time() + _REFRESH_INTERVAL
            try:
                await self._policy.evaluate(self._has_headroom)
                more = await self._reconcile(refresh=refresh)
            except Exception as error:
                # Backend exceptions and URLs may contain private data. Log only the category.
                _LOG.warning("warm_pool_retry error=%s delay=%.2f", type(error).__name__, backoff)
                try:
                    await asyncio.wait_for(self._stopping.wait(), backoff)
                except TimeoutError:
                    pass
                backoff = min(_MAX_BACKOFF, backoff * 2)
                continue
            if more or self._stopping.is_set():
                continue
            if not self._policy.enabled:
                return
            backoff = _MIN_BACKOFF
            try:
                delay = min(max(0, next_refresh - loop.time()), self._policy.seconds_until_evaluation())
                await asyncio.wait_for(self._wake.wait(), delay)
            except TimeoutError:
                pass

    async def _reconcile(self, *, refresh: bool) -> bool:
        """Keep up to target entries, retry cleanup, and admit at most one new creation at a time."""
        entries = await self._store.get_pool_entries()
        held, keep = len(entries), 0
        first_failure = None
        for sandbox_id, txn, state in entries:
            if self._stopping.is_set():
                return False
            try:
                if state == "cleaning" or keep >= self._policy.target:
                    if state != "cleaning" and not await self._store.set_pool_state(
                        sandbox_id, txn, expected_state=state, state="cleaning",
                    ):
                        # A concurrent claim transferred ownership.
                        continue
                    await self._clean(sandbox_id, txn)
                    held -= 1
                else:
                    keep += 1
                    if state == "ready" and refresh:
                        # Withdrawing before probing keeps checks and cleanup off claimed instances.
                        if not await self._store.set_pool_state(
                            sandbox_id, txn, expected_state="ready", state="preparing",
                        ):
                            continue
                        state = "preparing"
                    if state == "preparing":
                        await self._publish(sandbox_id, txn)
            except Exception as error:
                # One uncertain transaction remains charged while independent entries can progress.
                if first_failure is None:
                    first_failure = error
        more = held < self._policy.target and not self._stopping.is_set()
        if more:
            # Foreground contention is retried on a slot-release signal.
            more = await self._prepare()
        if first_failure is not None:
            raise first_failure
        return more

    async def _publish(self, sandbox_id: str, txn: str) -> None:
        """Verify the actual inventory and protected entry before making the original identity claimable."""
        record = await self._store.get(sandbox_id)
        try:
            if (record is None or record.transaction_id != txn or record.workspace_id is not None
                    or record.management_state not in {"pending", "active"}):
                raise SandboxMetadataConflict(sandbox_id)
            if not await self._wait_ready(record):
                return
            if record.management_state == "pending":
                # A prior process lost the acknowledgement; the complete, ready final inventory
                # is positive evidence that every expected container creation reached Docker.
                await self._store.activate(sandbox_id, txn, expected_version=record.version)
            try:
                await self._store.set_pool_state(sandbox_id, txn, expected_state="preparing", state="ready")
            finally:
                # An acknowledgement can be lost after the write committed. A waiter
                # always performs its own guarded SQLite claim after this notification.
                self._on_ready()
        except Exception:
            # A lost ready acknowledgement or a concurrent claim must not be converted to deletion.
            await self._store.set_pool_state(sandbox_id, txn, expected_state="preparing", state="cleaning")
            raise

    async def _wait_ready(self, record: SandboxLifecycleRecord) -> bool:
        """Allow a fresh Agent to start, with a finite retry window and interruptible polling."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + _READY_TIMEOUT
        while not self._stopping.is_set():
            observed = await self._runtime.get(record.sandbox_id)
            if not identities_match(record.sandbox_id, record, observed):
                raise SandboxMetadataConflict(record.sandbox_id)
            if observed.status == "ready":
                try:
                    await self._verify_entry(record)
                    return True
                except (SandboxAgentUnavailable, SandboxEndpointUnavailable):
                    # The verified proxy may briefly precede its listener or the upstream.
                    pass
            elif observed.status not in {"starting", "running"}:
                raise SandboxNotReady()
            remaining = deadline - loop.time()
            if remaining <= 0:
                raise SandboxNotReady()
            try:
                await asyncio.wait_for(self._stopping.wait(), min(_READY_INTERVAL, remaining))
            except TimeoutError:
                pass
        return False

    async def _verify_inventory(self, sandbox_id: str, txn: str) -> None:
        """Require a complete transaction-owned private inventory with the fixed network policy."""
        inspection = await self._runtime.inspect_resources(sandbox_id, expected_transaction_id=txn)
        if (inspection.sandbox_id != sandbox_id or inspection.classification != "all_present"
                or "egress" in inspection.found_resources):
            raise SandboxMetadataConflict(sandbox_id)

    async def _verify_entry(self, record: SandboxLifecycleRecord) -> None:
        """Send only the matched instance credential to its identity-verified loopback proxy."""
        await self._verify_inventory(record.sandbox_id, record.transaction_id)
        endpoint = await self._runtime.get_endpoint(record.sandbox_id)
        credential = await self._store.get_credential(record.sandbox_id, record.transaction_id)
        token = verified_endpoint_token(record, endpoint, credential)
        if token is None or self._probe is None:
            raise SandboxAgentUnavailable()
        await self._probe.check_authenticated(endpoint.url, token)

    async def _clean(self, sandbox_id: str, txn: str) -> None:
        """Reclaim only the original undistributed resources and their private volume."""
        record = await self._store.get(sandbox_id)
        if record is not None and (record.transaction_id != txn or record.workspace_id is not None):
            raise SandboxMetadataConflict(sandbox_id)
        if await self._store.creation_in_progress(sandbox_id, txn):
            # An empty scan after a crash cannot exclude a late daemon-side create. The final
            # complete pool topology, verified by original transaction, proves all creates arrived.
            await self._verify_inventory(sandbox_id, txn)
            await self._store.settle_creation(sandbox_id, txn, cleaned=False)
        if record is not None:
            record = await mark_deleting(self._store, record)
        await self._runtime.delete(sandbox_id, expected_transaction_id=txn, delete_workspace=True)
        if record is None:
            await self._store.settle_creation(sandbox_id, txn, cleaned=True)
        else:
            await remove_metadata(self._store, record)
