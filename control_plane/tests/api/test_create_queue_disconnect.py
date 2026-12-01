"""Exercise queue cancellation through a real ASGI disconnect notification."""

import asyncio

import httpx
import pytest

from control_plane.tests.fakes import create_test_app
from control_plane.tests.services.test_create_admission import AdmissionHarness


@pytest.mark.anyio
async def test_create_queue_disconnected_client_releases_its_seat():
    """A closed transport frees the only waiting seat before the cold holder finishes."""
    harness = AdmissionHarness()
    app = create_test_app(harness.runtime, store=harness.store, max_concurrent_creates=1,
                          create_queue_size=1, create_queue_timeout_seconds=5)
    listening, disconnected = asyncio.Event(), asyncio.Event()

    async def abandon(scope, receive, send):
        """Deliver the HTTP body, then disconnect while the ASGI application is waiting."""
        body_complete = False

        async def receive_client():
            """Supply a real http.disconnect only after the route has consumed the request body."""
            nonlocal body_complete
            if body_complete:
                listening.set()
                await disconnected.wait()
                return {"type": "http.disconnect"}
            message = await receive()
            body_complete = not message.get("more_body", False)
            return message

        await app(scope, receive_client, send)

    async with (httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://local") as control,
                httpx.AsyncClient(transport=httpx.ASGITransport(app=abandon), base_url="http://local") as client):
        holder = asyncio.create_task(control.post("/v1/sandboxes"))
        await asyncio.wait_for(harness.runtime.entered.get(), 2)
        waiting = asyncio.create_task(client.post("/v1/sandboxes"))
        try:
            await asyncio.wait_for(listening.wait(), 2)
            disconnected.set()
            assert (await asyncio.wait_for(waiting, 2)).status_code == 499
            assert app.state.service._admission.depth == 0 and len(harness.store.records) == 1
            replacement = asyncio.create_task(control.post("/v1/sandboxes"))
            async with asyncio.timeout(2):
                while not app.state.service._admission.depth:
                    await asyncio.sleep(0)
            harness.runtime.release.set()
            assert (await replacement).status_code == 200
        finally:
            disconnected.set()
            harness.runtime.release.set()
            await asyncio.gather(holder, waiting, return_exceptions=True)
