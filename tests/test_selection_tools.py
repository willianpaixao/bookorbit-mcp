"""Bulk writes on a query selection ("all books matching"): the dry run, the
expected_count guard, and the request bodies sent to BookOrbit's bulk routes."""

from __future__ import annotations

import json

import httpx
import pytest
from fastmcp import Client

import server

BASE = "http://bookorbit.test"
QUERY = f"{BASE}/api/v1/books/query"
EDIT = f"{BASE}/api/v1/books/bulk-edit-metadata"

NO_TAGS = server.all_of(server.rule("tag", "isEmpty"))


async def _call(name: str, args: dict):
    async with Client(server.mcp) as c:
        return await c.call_tool(name, args)


async def _error(name: str, args: dict) -> str:
    async with Client(server.mcp) as c:
        result = await c.call_tool(name, args, raise_on_error=False)
    assert result.is_error
    return result.content[0].text


def _bodies(route) -> list[dict]:
    return [json.loads(c.request.content) for c in route.calls]


def _page(total: int, ids: list[int] | None = None) -> httpx.Response:
    items = [{"id": i, "title": f"Book {i}", "authors": ["Ann"]} for i in ids or []]
    return httpx.Response(201, json={"items": items, "total": total, "page": 0, "size": 10})


def _edit_result(field: str, updated: int, skipped: int = 0) -> httpx.Response:
    return httpx.Response(
        201,
        json={
            "updatedBooks": updated,
            "fields": {field: {"updated": updated, "skippedLocked": skipped}},
        },
    )


# --- dry run ------------------------------------------------------------------------------


async def test_dry_run_is_the_default_and_writes_nothing(authed):
    query = authed.post(QUERY).mock(return_value=_page(42, [1, 2]))
    edit = authed.post(EDIT)

    result = await _call(
        "add_tags", {"tags": ["to-sort"], "selection": {"filters": {"missing": ["tags"]}}}
    )

    assert not edit.called
    assert result.data["dry_run"] is True
    assert result.data["matched"] == 42
    assert result.data["sample"] == [
        {"id": 1, "title": "Book 1", "authors": ["Ann"]},
        {"id": 2, "title": "Book 2", "authors": ["Ann"]},
    ]
    assert "expected_count=42" in result.data["next_step"]
    assert _bodies(query)[0]["filter"] == NO_TAGS


async def test_dry_run_scoped_to_a_library_uses_the_library_route(authed):
    route = authed.post(f"{BASE}/api/v1/libraries/3/books").mock(return_value=_page(7, [9]))
    result = await _call(
        "set_read_status", {"status": "read", "selection": {"library_id": 3, "query": "dune"}}
    )
    assert result.data["matched"] == 7
    assert _bodies(route)[0]["q"] == "dune"


async def test_empty_match_says_nothing_would_change(authed):
    authed.post(QUERY).mock(return_value=_page(0))
    result = await _call("set_personal_rating", {"rating": 5, "selection": {"query": "zzz"}})
    assert result.data["matched"] == 0
    assert "nothing would change" in result.data["next_step"]


# --- applying -----------------------------------------------------------------------------


async def test_apply_sends_the_server_side_query_selection(authed):
    authed.post(f"{BASE}/api/v1/libraries/1/books").mock(return_value=_page(42, [1]))
    edit = authed.post(EDIT).mock(return_value=_edit_result("tags", updated=40, skipped=2))

    result = await _call(
        "add_tags",
        {
            "tags": ["to-sort"],
            "selection": {"filters": {"missing": ["tags"]}, "library_id": 1},
            "dry_run": False,
            "expected_count": 42,
        },
    )

    assert _bodies(edit) == [
        {
            "query": {"libraryId": 1, "filter": NO_TAGS},
            "fields": {"tags": {"mode": "add", "values": ["to-sort"]}},
        }
    ]
    assert result.data == {"matched": 42, "updated_books": 40, "skipped_locked": 2}


async def test_apply_refuses_when_the_count_changed(authed):
    authed.post(QUERY).mock(return_value=_page(43, [1]))
    edit = authed.post(EDIT)
    message = await _error(
        "add_tags",
        {
            "tags": ["x"],
            "selection": {"query": "dune"},
            "dry_run": False,
            "expected_count": 42,
        },
    )
    assert "now matches 43 books, not 42" in message
    assert not edit.called


async def test_apply_needs_expected_count(authed):
    authed.post(QUERY).mock(return_value=_page(5, [1]))
    message = await _error(
        "set_read_status",
        {"status": "read", "selection": {"query": "dune"}, "dry_run": False},
    )
    assert "needs expected_count" in message


@pytest.mark.parametrize(
    ("tool", "args", "path", "expected"),
    [
        (
            "set_read_status",
            {"status": "read", "finished_at": "2026-11-01"},
            "bulk-set-status",
            {"status": "read", "finishedAt": "2026-11-01"},
        ),
        ("set_personal_rating", {"rating": None}, "bulk-set-rating", {"rating": None}),
        ("set_field_locks", {"lock": ["all"]}, "bulk-set-metadata-lock", {"locked": True}),
    ],
)
async def test_other_bulk_routes_take_the_selection(authed, tool, args, path, expected):
    authed.post(QUERY).mock(return_value=_page(3, [1]))
    route = authed.post(f"{BASE}/api/v1/books/{path}").mock(return_value=httpx.Response(204))
    result = await _call(
        tool,
        {**args, "selection": {"query": "dune"}, "dry_run": False, "expected_count": 3},
    )
    assert _bodies(route) == [{"query": {"q": "dune"}, **expected}]
    assert result.data["matched"] == 3


async def test_all_selects_every_book(authed):
    authed.post(QUERY).mock(return_value=_page(900, [1]))
    route = authed.post(f"{BASE}/api/v1/books/bulk-set-metadata-lock").mock(
        return_value=httpx.Response(204)
    )
    await _call(
        "set_field_locks",
        {"unlock": ["all"], "selection": {"all": True}, "dry_run": False, "expected_count": 900},
    )
    assert _bodies(route) == [{"query": {}, "locked": False}]


# --- validation -------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("selection", "match"),
    [
        ({"filters": {}}, "matches every book"),
        ({"all": True, "query": "x"}, "can't be combined"),
        ({"library": 1}, "Unknown selection key"),
        ({"library_id": "1"}, "positive integer"),
        ({"filters": {"missing": ["nope"]}}, "Unknown missing field"),
    ],
)
async def test_bad_selections_are_rejected_before_any_request(authed, selection, match):
    query = authed.post(QUERY)
    assert match in await _error("add_tags", {"tags": ["x"], "selection": selection})
    assert not query.called


async def test_book_ids_and_selection_are_exclusive(authed):
    assert "not both" in await _error(
        "add_tags", {"tags": ["x"], "book_ids": [1], "selection": {"query": "x"}}
    )


async def test_per_field_locks_need_book_ids(authed):
    assert "per-field locks need book_ids" in await _error(
        "set_field_locks", {"lock": ["title"], "selection": {"query": "x"}}
    )


async def test_book_ids_still_write_without_a_dry_run(authed):
    route = authed.post(f"{BASE}/api/v1/books/bulk-set-status").mock(
        return_value=httpx.Response(204)
    )
    result = await _call("set_read_status", {"status": "reading", "book_ids": [4]})
    assert _bodies(route) == [{"bookIds": [4], "status": "reading"}]
    assert result.data == {"book_ids": [4], "status": "reading"}


# --- bulk_update_metadata ---------------------------------------------------------------------


async def test_bulk_update_selection_single_call_uses_the_query(authed):
    authed.post(QUERY).mock(return_value=_page(10, [1]))
    edit = authed.post(EDIT).mock(return_value=_edit_result("publisher", updated=10))
    result = await _call(
        "bulk_update_metadata",
        {
            "selection": {"query": "tor"},
            "patch": {"metadata": {"publisher": "Tor"}},
            "dry_run": False,
            "expected_count": 10,
        },
    )
    assert _bodies(edit) == [{"query": {"q": "tor"}, "fields": {"publisher": {"value": "Tor"}}}]
    assert result.data == {
        "matched": 10,
        "calls": [{"fields": ["publisher"], "updated_books": 10}],
        "skipped_locked": {"publisher": 0},
    }


async def test_bulk_update_selection_two_calls_use_fixed_ids(authed):
    # Count check, then the id listing (one page).
    authed.post(QUERY).mock(side_effect=[_page(2, [1]), _page(2, [5, 6])])
    edit = authed.post(EDIT).mock(return_value=_edit_result("tags", updated=2))
    result = await _call(
        "bulk_update_metadata",
        {
            "selection": {"filters": {"missing": ["genres"]}},
            "patch": {"genres": {"add": ["SF"]}, "tags": {"remove": ["todo"]}},
            "dry_run": False,
            "expected_count": 2,
        },
    )
    assert _bodies(edit) == [
        {"bookIds": [5, 6], "fields": {"genres": {"mode": "add", "values": ["SF"]}}},
        {"bookIds": [5, 6], "fields": {"tags": {"mode": "remove", "values": ["todo"]}}},
    ]
    assert [c["fields"] for c in result.data["calls"]] == [["genres"], ["tags"]]


async def test_bulk_update_selection_refuses_per_book_fields_before_counting(authed):
    query = authed.post(QUERY)
    message = await _error(
        "bulk_update_metadata",
        {"selection": {"query": "x"}, "patch": {"metadata": {"isbn13": "9780441013593"}}},
    )
    assert "isbn13 must be written per book" in message
    assert not query.called


async def test_bulk_update_selection_excludes_items(authed):
    assert "not several" in await _error(
        "bulk_update_metadata",
        {"selection": {"query": "x"}, "items": [{"book_id": 1, "patch": {"tags": {"add": ["a"]}}}]},
    )


# --- refresh_metadata -------------------------------------------------------------------------


async def test_refresh_metadata_selection_preview_counts(authed):
    authed.post(QUERY).mock(return_value=_page(12, [1]))
    result = await _call("refresh_metadata", {"selection": {"filters": {"missing": ["isbn"]}}})
    assert result.data["preview"] is True
    assert result.data["matched"] == 12


async def test_refresh_metadata_selection_streams_with_the_query(authed):
    authed.post(QUERY).mock(return_value=_page(2, [1]))
    sse = (
        'data: {"bookId": 1, "success": true}\n\n'
        'data: {"bookId": 2, "success": false, "error": "no match"}\n\n'
        'data: {"done": true, "processed": 2, "failed": 1}\n\n'
    )
    route = authed.post(f"{BASE}/api/v1/books/bulk-refresh-metadata").mock(
        return_value=httpx.Response(200, text=sse, headers={"content-type": "text/event-stream"})
    )
    result = await _call(
        "refresh_metadata",
        {
            "selection": {"query": "dune"},
            "preview": False,
            "expected_count": 2,
            "ignore_cache": True,
        },
    )
    assert _bodies(route) == [{"query": {"q": "dune"}, "ignoreCache": True}]
    assert result.data["matched"] == 2
    assert result.data["refreshed"] == [1]
    assert result.data["failed"] == [{"book_id": 2, "error": "no match"}]
