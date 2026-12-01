"""Exercise the paginated workspace metadata contract over the SDK HTTP boundary."""

from dataclasses import FrozenInstanceError
from datetime import datetime

import pytest

import agent_sandbox
from agent_sandbox import ProtocolError, WorkspaceInfo
from test_client import CONTROL, SBX, STAMP, WSP, Recorder, ok_response, workspace_payload
from test_sandbox_list import cursor_for


OTHER_WSP = "wsp_" + "4" * 32


def test_workspace_page_and_manual_continuation():
    """A control-plane request returns immutable workspace facts and an exclusive cursor."""
    cursor = cursor_for(WSP)
    recorder = Recorder(
        ok_response({"items": [workspace_payload()], "next_cursor": cursor}),
        ok_response({"items": [workspace_payload(workspace_id=OTHER_WSP, status="occupied",
                                                sandbox_id=SBX)], "next_cursor": None}),
    )
    with recorder.client(api_key="admin") as client:
        first = client.list_workspaces(limit=1)
        assert len(recorder.requests) == 1
        assert isinstance(first, agent_sandbox.WorkspaceListPage)
        assert first.items == (WorkspaceInfo(WSP, "available", datetime.fromisoformat(STAMP)),)
        with pytest.raises(FrozenInstanceError):
            first.next_cursor = None
        assert first.next_cursor == cursor
        second = client.list_workspaces(limit=100, cursor=first.next_cursor)
        assert second.items == (WorkspaceInfo(OTHER_WSP, "occupied", datetime.fromisoformat(STAMP), SBX),)
        assert second.next_cursor is None
    first_request, second_request = recorder.requests
    assert str(first_request.url) == CONTROL + "/v1/workspaces?limit=1"
    assert all(r.method == "GET" and r.headers["authorization"] == "Bearer admin" for r in recorder.requests)
    assert dict(second_request.url.params) == {"limit": "100", "cursor": cursor}


def test_empty_workspace_page_with_default_parameters():
    """The first page needs no cursor or capacity counters and can be empty."""
    recorder = Recorder(ok_response({"items": [], "next_cursor": None}))
    with recorder.client() as client:
        page = client.list_workspaces()
    assert page.items == () and page.next_cursor is None
    assert dict(recorder.requests[0].url.params) == {"limit": "20"}
    assert "authorization" not in recorder.requests[0].headers


def test_workspace_page_includes_transitional_records_in_creation_order():
    """Pending and deleting workspaces remain visible with a nullable holder."""
    rows = [
        workspace_payload(workspace_id=OTHER_WSP, status="pending", created_at="2026-11-02T00:00:00Z"),
        workspace_payload(status="deleting"),
    ]
    recorder = Recorder(ok_response({"items": rows, "next_cursor": None}))
    with recorder.client() as client:
        page = client.list_workspaces()
    assert [(item.status, item.sandbox_id) for item in page.items] == [("pending", None), ("deleting", None)]


@pytest.mark.parametrize("options", [
    {"limit": True}, {"limit": 0}, {"limit": 101}, {"limit": "1"},
    {"cursor": ""}, {"cursor": cursor_for(SBX)}, {"cursor": "v1.@"},
])
def test_bad_workspace_pagination_fails_before_http(options):
    """Workspace listing rejects bad limits, malformed cursors and sandbox boundaries locally."""
    recorder = Recorder()
    with recorder.client() as client, pytest.raises(ValueError):
        client.list_workspaces(**options)
    assert not recorder.requests


@pytest.mark.parametrize("body,options", [
    ({"items": []}, {}),
    ({"next_cursor": None}, {}),
    ({"items": {}, "next_cursor": None}, {}),
    ({"items": [{}], "next_cursor": None}, {}),
    ({"items": [workspace_payload(status="unknown")], "next_cursor": None}, {}),
    ({"items": [workspace_payload(status="occupied")], "next_cursor": None}, {}),
    ({"items": [workspace_payload(sandbox_id=SBX)], "next_cursor": None}, {}),
    ({"items": [workspace_payload(created_at="2026-11-03T01:02:03.1234567Z")], "next_cursor": None}, {}),
    ({"items": [workspace_payload(), workspace_payload(workspace_id=OTHER_WSP)], "next_cursor": None}, {"limit": 1}),
    ({"items": [workspace_payload(workspace_id=OTHER_WSP), workspace_payload()], "next_cursor": None}, {}),
    ({"items": [workspace_payload(), workspace_payload(created_at="2027-01-01T00:00:00Z")], "next_cursor": None}, {}),
    ({"items": [workspace_payload()], "next_cursor": None}, {"cursor": cursor_for(WSP)}),
    ({"items": [workspace_payload()], "next_cursor": cursor_for(WSP)}, {}),
    ({"items": [workspace_payload()], "next_cursor": cursor_for(SBX)}, {"limit": 1}),
    ({"items": [workspace_payload()], "next_cursor": cursor_for(OTHER_WSP)}, {"limit": 1}),
    ({"items": [], "next_cursor": cursor_for(WSP)}, {"limit": 1}),
])
def test_malformed_workspace_page_is_protocol_error(body, options):
    """Reject inconsistent workspace summaries, order, bounds or continuation before returning a page."""
    recorder = Recorder(ok_response(body))
    with recorder.client() as client, pytest.raises(ProtocolError):
        client.list_workspaces(**options)
