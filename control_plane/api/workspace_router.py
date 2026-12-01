"""Independent persistent workspace HTTP contracts over the shared Service."""

import asyncio
from typing import Annotated

from fastapi import APIRouter, Path, Request
from fastapi.responses import JSONResponse

from control_plane.api.errors import domain_error_response
from control_plane.api.request import (
    MAX_JSON_BODY_BYTES,
    RequestBodyTooLarge,
    parse_list_page,
    parse_workspace_environment,
    read_json_object,
)
from control_plane.api.response import error_response, success_response
from control_plane.domain.errors import SandboxEnvironmentNotRegistered, SandboxError, WorkspaceListTimeout
from control_plane.domain.sandbox import format_utc_datetime
from control_plane.domain.workspace import WorkspaceSummary
from control_plane.services.sandbox_service import SandboxService

WorkspaceID = Annotated[str, Path(pattern=r"^wsp_[0-9a-f]{32}$")]


def _workspace_data(item: WorkspaceSummary) -> dict[str, str | None]:
    """Expose public identity and occupancy without tokens, image IDs or Docker names."""
    return {
        "workspace_id": item.workspace_id,
        "status": item.status,
        "sandbox_id": item.sandbox_id,
        "created_at": format_utc_datetime(item.created_at),
    }


def workspace_router(service: SandboxService, workspace_query_timeout: float) -> APIRouter:
    """Register bounded read-only lookup and Service-managed workspace mutations."""
    router = APIRouter()

    @router.get("/v1/workspaces")
    async def list_workspaces(request: Request) -> JSONResponse:
        """Return a bounded page of persisted workspace summaries under the read deadline."""
        deadline = asyncio.timeout(workspace_query_timeout)
        try:
            limit, cursor = parse_list_page(request)
            async with deadline:
                page = await service.list_workspaces(limit=limit, cursor=cursor)
        except ValueError:
            response = error_response(400, "invalid workspace list parameters")
        except (TimeoutError, SandboxError) as error:
            # Cleanup can surface a late storage failure after the read deadline.
            if isinstance(error, TimeoutError) or deadline.expired():
                response = domain_error_response(WorkspaceListTimeout())
            else:
                response = domain_error_response(error)
        else:
            response = success_response({
                "items": [_workspace_data(item) for item in page.items], "next_cursor": page.next_cursor,
            })
        response.headers["Cache-Control"] = "no-store"
        return response

    @router.post("/v1/workspaces")
    async def create_workspace(request: Request) -> JSONResponse:
        """Strictly validate the bounded environment-only body before allocating identity."""
        try:
            payload = await read_json_object(request, allow_empty=True)
            environment = parse_workspace_environment(payload)
        except RequestBodyTooLarge:
            return error_response(413, f"creation request body must not exceed {MAX_JSON_BODY_BYTES} bytes")
        except ValueError:
            return error_response(400, "invalid workspace creation options")
        try:
            record = await service.create_workspace(environment=environment)
        except SandboxEnvironmentNotRegistered:
            return error_response(400, "invalid workspace creation options")
        except SandboxError as error:
            return domain_error_response(error)
        return success_response(_workspace_data(record.summary()))

    @router.get("/v1/workspaces/{workspace_id}")
    async def get_workspace(workspace_id: WorkspaceID) -> JSONResponse:
        """Query persisted identity and verified runtime facts within one read deadline."""
        try:
            record = await asyncio.wait_for(
                service.get_workspace(workspace_id), timeout=workspace_query_timeout,
            )
        except TimeoutError:
            return error_response(504, "workspace query timed out")
        except SandboxError as error:
            return domain_error_response(error)
        return success_response(_workspace_data(record.summary()))

    @router.delete("/v1/workspaces/{workspace_id}")
    async def delete_workspace(workspace_id: WorkspaceID) -> JSONResponse:
        """Delete an unoccupied workspace only after Service settles runtime and metadata work."""
        try:
            await service.delete_workspace(workspace_id)
        except SandboxError as error:
            return domain_error_response(error)
        return success_response()

    return router
