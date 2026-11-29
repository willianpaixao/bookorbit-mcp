"""The library-wide metadata fetch job tools (/book-metadata-fetch)."""

from __future__ import annotations

import json

import httpx
import pytest
from fastmcp import Client

import server

BASE = "http://bookorbit.test"
FETCH = f"{BASE}/api/v1/book-metadata-fetch"

CONDITIONS = {
    "scoreThreshold": {"enabled": True, "threshold": 60},
    "missingFields": {"enabled": False, "fields": ["cover", "description"]},
    "neverFetched": {"enabled": True},
}
GLOBAL = {"enabled": False, "triggerOnImport": False, "conditions": CONDITIONS}


async def _call(name: str, args: dict | None = None):
    async with Client(server.mcp) as c:
        return await c.call_tool(name, args or {})


async def _error(name: str, args: dict) -> str:
    async with Client(server.mcp) as c:
        result = await c.call_tool(name, args, raise_on_error=False)
    assert result.is_error
    return result.content[0].text


def _body(route) -> dict:
    return json.loads(route.calls.last.request.content)


def _library(library_id: int, name: str, override=None, threshold: int = 60) -> dict:
    conditions = {**CONDITIONS, "scoreThreshold": {"enabled": True, "threshold": threshold}}
    return {
        "libraryId": library_id,
        "libraryName": name,
        "enabled": False,
        "triggerOnImport": False,
        "conditions": conditions,
        "override": override,
        "lastRunAt": None,
        "lastQueuedCount": None,
    }


# --- reads --------------------------------------------------------------------------------


async def test_status(authed):
    status = {"queued": 3, "processing": 1, "failed": 0, "latestFailureAt": None, "paused": False}
    authed.get(f"{FETCH}/status").mock(return_value=httpx.Response(200, json=status))
    result = await _call("get_metadata_fetch_status")
    assert result.data == status


async def test_config_global_and_libraries(authed):
    authed.get(f"{FETCH}/config").mock(return_value=httpx.Response(200, json=GLOBAL))
    authed.get(f"{FETCH}/config/libraries").mock(
        return_value=httpx.Response(200, json=[_library(1, "Books")])
    )
    result = await _call("get_metadata_fetch_config")
    assert result.data["global"] == GLOBAL
    assert result.data["libraries"][0]["libraryName"] == "Books"


async def test_failures_page_is_clamped(authed):
    route = authed.get(f"{FETCH}/failed").mock(
        return_value=httpx.Response(200, json={"items": [], "total": 0, "page": 1, "limit": 100})
    )
    await _call("get_metadata_fetch_failures", {"page": 0, "limit": 500})
    assert dict(route.calls.last.request.url.params) == {"page": "1", "limit": "100"}


# --- preview ----------------------------------------------------------------------------------


async def test_preview_merges_conditions_onto_the_global_rule(authed):
    authed.get(f"{FETCH}/config").mock(return_value=httpx.Response(200, json=GLOBAL))
    breakdown = authed.post(f"{FETCH}/preview-breakdown").mock(
        return_value=httpx.Response(201, json={"total": 100, "matching": 12})
    )
    books = authed.post(f"{FETCH}/preview-books").mock(
        return_value=httpx.Response(201, json={"items": [{"bookId": 4}], "total": 12})
    )

    result = await _call(
        "preview_metadata_fetch",
        {
            "conditions": {"missingFields": {"enabled": True}},
            "library_ids": [1],
            "sample": 5,
        },
    )

    expected = {
        **CONDITIONS,
        "missingFields": {"enabled": True, "fields": ["cover", "description"]},
    }
    assert _body(breakdown) == {"conditions": expected, "libraryIds": [1]}
    assert _body(books) == {"conditions": expected, "libraryIds": [1], "limit": 5}
    assert result.data["breakdown"]["matching"] == 12
    assert result.data["books"] == [{"bookId": 4}]


@pytest.mark.parametrize(
    ("conditions", "match"),
    [
        ({"score": {}}, "Unknown condition"),
        ({"scoreThreshold": {"threshold": 101}}, "0 to 100"),
        ({"missingFields": {"fields": ["isbn13"]}}, "Unknown missing field"),
        ({"neverFetched": {"enabled": "yes"}}, "true or false"),
    ],
)
async def test_bad_conditions_are_rejected(authed, conditions, match):
    authed.get(f"{FETCH}/config").mock(return_value=httpx.Response(200, json=GLOBAL))
    assert match in await _error("preview_metadata_fetch", {"conditions": conditions})


# --- config updates ---------------------------------------------------------------------------


async def test_global_update_reads_merges_and_puts_the_whole_rule(authed):
    authed.get(f"{FETCH}/config").mock(return_value=httpx.Response(200, json=GLOBAL))
    put = authed.put(f"{FETCH}/config").mock(return_value=httpx.Response(200, json=GLOBAL))
    await _call(
        "update_metadata_fetch_config",
        {"trigger_on_import": True, "conditions": {"scoreThreshold": {"threshold": 40}}},
    )
    assert _body(put) == {
        "enabled": False,
        "triggerOnImport": True,
        "conditions": {**CONDITIONS, "scoreThreshold": {"enabled": True, "threshold": 40}},
    }


async def test_library_update_merges_into_the_existing_override(authed):
    current = _library(2, "Comics", override={"conditions": {"neverFetched": {"enabled": False}}})
    authed.get(f"{FETCH}/config/libraries/2").mock(return_value=httpx.Response(200, json=current))
    put = authed.put(f"{FETCH}/config/libraries/2").mock(
        return_value=httpx.Response(200, json=current)
    )
    await _call(
        "update_metadata_fetch_config",
        {"library_id": 2, "enabled": True, "conditions": {"scoreThreshold": {"threshold": 30}}},
    )
    assert _body(put) == {
        "enabled": True,
        "conditions": {
            "neverFetched": {"enabled": False},
            "scoreThreshold": {"threshold": 30},
        },
    }


async def test_library_reset_clears_the_override(authed):
    put = authed.put(f"{FETCH}/config/libraries/2").mock(
        return_value=httpx.Response(200, json=_library(2, "Comics"))
    )
    await _call("update_metadata_fetch_config", {"library_id": 2, "reset": True})
    assert _body(put) == {}


@pytest.mark.parametrize(
    ("args", "match"),
    [
        ({}, "at least one of"),
        ({"reset": True}, "pass library_id"),
        ({"library_id": 2, "reset": True, "enabled": True}, "pass nothing else"),
    ],
)
async def test_update_validates(authed, args, match):
    assert match in await _error("update_metadata_fetch_config", args)


# --- runs and control -------------------------------------------------------------------------


async def test_run_dry_run_counts_each_library_with_its_effective_rule(authed):
    authed.get(f"{FETCH}/config/libraries").mock(
        return_value=httpx.Response(
            200, json=[_library(1, "Books"), _library(2, "Comics", threshold=30)]
        )
    )
    count = authed.post(f"{FETCH}/preview-count").mock(
        side_effect=[
            httpx.Response(201, json={"count": 10}),
            httpx.Response(201, json={"count": 4}),
        ]
    )
    run = authed.post(f"{FETCH}/run")

    result = await _call("run_metadata_fetch")

    assert not run.called
    bodies = [json.loads(c.request.content) for c in count.calls]
    assert bodies[1] == {
        "conditions": {**CONDITIONS, "scoreThreshold": {"enabled": True, "threshold": 30}},
        "libraryId": 2,
    }
    assert result.data["total"] == 14
    assert [lib["matching"] for lib in result.data["libraries"]] == [10, 4]


async def test_run_dry_run_unknown_library(authed):
    authed.get(f"{FETCH}/config/libraries").mock(
        return_value=httpx.Response(200, json=[_library(1, "Books")])
    )
    assert "Unknown book library id 9" in await _error("run_metadata_fetch", {"library_id": 9})


@pytest.mark.parametrize(
    ("args", "path", "body"),
    [
        ({}, "run", {}),
        ({"library_id": 2, "ignore_cache": True}, "run/2", {"ignoreCache": True}),
    ],
)
async def test_run_queues(authed, args, path, body):
    route = authed.post(f"{FETCH}/{path}").mock(
        return_value=httpx.Response(201, json={"queued": 7})
    )
    result = await _call("run_metadata_fetch", {**args, "dry_run": False})
    assert _body(route) == body
    assert result.data["queued"] == 7


@pytest.mark.parametrize(
    ("action", "path", "answer"),
    [
        ("pause", "pause", {"paused": True}),
        ("resume", "resume", {"paused": False}),
        ("cancel", "cancel", {"cancelled": True}),
        ("retry_failed", "retry-failed", {"requeued": 2}),
    ],
)
async def test_control(authed, action, path, answer):
    authed.post(f"{FETCH}/{path}").mock(return_value=httpx.Response(201, json=answer))
    result = await _call("control_metadata_fetch", {"action": action})
    assert result.data == answer


async def test_a_newer_servers_rule_is_passed_through_unchecked(authed):
    # v3.10 added originalPublishedYear; a rule saved there must not break the tools.
    newer = {
        **GLOBAL,
        "conditions": {
            **CONDITIONS,
            "missingFields": {"enabled": True, "fields": ["originalPublishedYear"]},
        },
    }
    authed.get(f"{FETCH}/config").mock(return_value=httpx.Response(200, json=newer))
    put = authed.put(f"{FETCH}/config").mock(return_value=httpx.Response(200, json=newer))
    await _call("update_metadata_fetch_config", {"enabled": True})
    assert _body(put)["conditions"]["missingFields"]["fields"] == ["originalPublishedYear"]
