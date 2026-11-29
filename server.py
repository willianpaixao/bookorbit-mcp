"""BookOrbit MCP server.

Wraps a self-hosted BookOrbit instance's REST API (`/api/v1/...`) so Claude can
search your library, read and edit metadata, manage collections, and track reading
progress. Runs on your machine and talks to your BookOrbit over HTTP; serves MCP
over HTTP (default) or stdio, selected with MCP_TRANSPORT.

Auth: a BookOrbit API key (BOOKORBIT_API_KEY), sent as `X-Api-Key` on every
request. Create one under Settings > You > API keys.
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import math
import os
import re
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager, suppress
from typing import Any, Literal, get_args

import httpx
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel

from log import configure_logging, get_logger

# --- Configuration (from environment) --------------------------------------

BASE_URL = os.environ.get("BOOKORBIT_URL", "http://localhost:3000").rstrip("/")
API_KEY = os.environ.get("BOOKORBIT_API_KEY", "").strip() or None
# Per-request timeout (seconds). Metadata writes regenerate covers server-side and
# can be slow, so default generously; override with BOOKORBIT_TIMEOUT.
TIMEOUT = float(os.environ.get("BOOKORBIT_TIMEOUT", "120"))
# Retries (with exponential backoff) for transient failures: timeouts and 429/5xx.
RETRIES = int(os.environ.get("BOOKORBIT_RETRIES", "2"))
BACKOFF = float(os.environ.get("BOOKORBIT_BACKOFF", "0.5"))

log = get_logger("bookorbit")

ReadStatus = Literal[
    "unread",
    "want_to_read",
    "reading",
    "on_hold",
    "rereading",
    "read",
    "skimmed",
    "abandoned",
]


# --- BookOrbit HTTP client (API key) ----------------------------------------


class BookOrbitError(ToolError):
    """Raised when the BookOrbit API returns an error or auth is misconfigured.

    Subclasses FastMCP's ToolError so the message is treated as intentional,
    client-facing detail (and survives if mask_error_details is ever enabled).
    """


# HTTP statuses that warrant a transient retry (rate limit + gateway/unavailable).
_RETRYABLE_STATUS = frozenset({429, 502, 503, 504})

# Actionable hints for BookOrbit's API-key error codes (docs/API_KEYS.md upstream).
_ERROR_HINTS = {
    "API_KEY_READ_ONLY": "This API key is read-only; use a 'Read and write' key for write tools.",
    "API_KEY_ROUTE_FORBIDDEN": "BookOrbit does not allow API keys on this route.",
    "API_KEYS_DISABLED": "API keys are turned off on this BookOrbit server "
    "(Settings > Admin > API keys).",
}


def _api_error(method: str, path: str, resp: httpx.Response) -> BookOrbitError:
    """Build a BookOrbitError from an error response, surfacing BookOrbit's
    `errorCode` and `message` (which names a missing permission on 403s)."""
    try:
        body = resp.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        return BookOrbitError(f"{method} {path} -> {resp.status_code}: {resp.text}")

    code = body.get("errorCode")
    message = body.get("message")
    if isinstance(message, list):  # validation errors may arrive as a list
        message = "; ".join(str(m) for m in message)
    hint = _ERROR_HINTS.get(code) if isinstance(code, str) else None
    if hint is None and resp.status_code == 401:
        hint = "The API key was rejected: it is unknown, expired, revoked or malformed."
    parts = [f"{method} {path} -> {resp.status_code}"]
    if code:
        parts.append(f"[{code}]")
    message = str(message or resp.reason_phrase).rstrip(".")
    if hint and message.lower() in hint.lower():
        message = ""  # the hint already says it
    detail = f"{' '.join(parts)}: {message}" if message else " ".join(parts)
    if not hint:
        return BookOrbitError(detail)
    return BookOrbitError(f"{detail}. {hint}" if message else f"{detail}: {hint}")


# --- Book query building and validation (BookOrbit v3.8.0) -------------------
#
# BookOrbit validates `POST /books/query` bodies server-side but answers a bad one
# with a bare "Bad Request Exception", so queries are checked here first and fail
# with a message that says what is wrong. The tables mirror v3.8.0's
# packages/types/src/query.ts and server/src/modules/book/utils/group-rule.validator.ts.

# Max books per page; page * size may not exceed QUERY_OFFSET_MAX.
QUERY_PAGE_SIZE_MAX = 200
QUERY_OFFSET_MAX = 1_000_000
# Groups nest at most this deep, counting the top-level group.
FILTER_MAX_DEPTH = 5
SORT_SPECS_MAX = 5
RULE_LIST_VALUES_MAX = 20

_TEXT_OPS = ("contains", "notContains", "startsWith", "endsWith", "eq", "notEq")
_PRESENCE_OPS = ("isEmpty", "isNotEmpty")
_NUMERIC_OPS = ("eq", "notEq", "gt", "gte", "lt", "lte", "between")
_DATE_OPS = ("before", "after", "between", "withinLast", "moreThanAgo")
_SET_OPS = ("includesAny", "includesAll", "excludesAll")

# Rule field -> the operators BookOrbit accepts for it. List values for author,
# genre, tag, collection, library, format, readStatus and publisher/series/language
# set rules are matched by NAME (e.g. a collection's name, not its id).
FIELD_OPERATORS: dict[str, frozenset[str]] = {
    "title": frozenset(_TEXT_OPS + _PRESENCE_OPS),
    "publisher": frozenset(
        ("contains", "notContains", "eq", "notEq", "includesAny", "excludesAll") + _PRESENCE_OPS
    ),
    "language": frozenset(("eq", "notEq", "includesAny", "excludesAll") + _PRESENCE_OPS),
    "series": frozenset(
        ("contains", "notContains", "eq", "notEq", "includesAny", "excludesAll") + _PRESENCE_OPS
    ),
    "author": frozenset(_SET_OPS + _PRESENCE_OPS),
    "genre": frozenset(_SET_OPS + _PRESENCE_OPS),
    "tag": frozenset(_SET_OPS + _PRESENCE_OPS),
    "collection": frozenset(("includesAny", "excludesAll") + _PRESENCE_OPS),
    "library": frozenset(("includesAny", "excludesAll")),
    "format": frozenset(("includesAny", "excludesAll")),
    "fileSize": frozenset(_NUMERIC_OPS + _PRESENCE_OPS),
    "publishedDate": frozenset(_DATE_OPS + _PRESENCE_OPS),
    "publishedYear": frozenset(_NUMERIC_OPS + _PRESENCE_OPS),
    "seriesIndex": frozenset(_NUMERIC_OPS + _PRESENCE_OPS),
    "pageCount": frozenset(("gt", "gte", "lt", "lte", "between") + _PRESENCE_OPS),
    "addedAt": frozenset(_DATE_OPS),
    "startedAt": frozenset(_DATE_OPS + _PRESENCE_OPS),
    "finishedAt": frozenset(_DATE_OPS + _PRESENCE_OPS),
    "fileAvailability": frozenset(("isMissing", "isPresent")),
    "rating": frozenset(("eq", "gt", "gte", "lt", "lte") + _PRESENCE_OPS),
    "communityRating": frozenset(_NUMERIC_OPS + _PRESENCE_OPS),
    "communityRatingCount": frozenset(_NUMERIC_OPS + _PRESENCE_OPS),
    "readProgress": frozenset(("isUnread", "isInProgress", "isFinished")),
    "readStatus": frozenset(("includesAny", "excludesAll") + _PRESENCE_OPS),
    "description": frozenset(_PRESENCE_OPS),
    "isbn": frozenset(("eq",) + _PRESENCE_OPS),
    "metadataScore": frozenset(("gt", "gte", "lt", "lte", "between") + _PRESENCE_OPS),
    "cover": frozenset(("isMissing", "isPresent")),
    "audioCover": frozenset(("isMissing", "isPresent")),
    "lockStatus": frozenset(("isLocked", "isUnlocked")),
    "seriesStatus": frozenset(("isUpNext",)),
}
# Operators a custom metadata field (`custom:<id>`) may use, across all field types.
CUSTOM_FIELD_OPERATORS = frozenset(
    _TEXT_OPS + _PRESENCE_OPS + _NUMERIC_OPS + _DATE_OPS + ("isTrue", "isFalse")
)
_CUSTOM_FIELD_RE = re.compile(r"^custom:[1-9]\d{0,8}$")
_COMMUNITY_RATING_FIELDS = frozenset(("communityRating", "communityRatingCount"))
# Static rule fields whose before/after/between values must be dates.
_DATE_VALUE_FIELDS = frozenset(("addedAt", "startedAt", "finishedAt", "publishedDate"))
_DATE_KEY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_DATETIME_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$"
)

SORT_FIELDS = frozenset(
    (
        "relevance",
        "author",
        "title",
        "series",
        "seriesIndex",
        "addedAt",
        "updatedAt",
        "publishedDate",
        "publishedYear",
        "pageCount",
        "rating",
        "publisher",
        "fileSize",
        "readProgress",
        "readStatus",
        "format",
        "lastReadAt",
        "startedAt",
        "finishedAt",
        "random",
        "language",
        "metadataScore",
        "collectionOrder",
    )
)
# Sort fields that only make sense inside one collection.
COLLECTION_SORT_FIELDS = frozenset(("collectionOrder",))

READ_STATUSES = (
    "unread",
    "want_to_read",
    "reading",
    "on_hold",
    "rereading",
    "read",
    "skimmed",
    "abandoned",
)


def rule(
    field: str,
    operator: str,
    value: Any = None,
    value_to: Any = None,
    *,
    provider: str | None = None,
) -> dict[str, Any]:
    """Build one filter rule, e.g. `rule("genre", "includesAny", ["Fantasy"])`."""
    node: dict[str, Any] = {"type": "rule", "field": field, "operator": operator}
    if value is not None:
        node["value"] = value
    if value_to is not None:
        node["valueTo"] = value_to
    if provider is not None:
        node["provider"] = provider
    return node


def all_of(*rules: dict[str, Any]) -> dict[str, Any]:
    """A group that matches books satisfying every rule (AND)."""
    return {"type": "group", "join": "AND", "rules": list(rules)}


def any_of(*rules: dict[str, Any]) -> dict[str, Any]:
    """A group that matches books satisfying at least one rule (OR)."""
    return {"type": "group", "join": "OR", "rules": list(rules)}


def sort_by(field: str, direction: Literal["asc", "desc"] = "asc") -> dict[str, str]:
    """One sort spec. BookOrbit's key is `dir`, not `direction`."""
    return {"field": field, "dir": direction}


def _is_rule_date(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, (int, float)):
        return math.isfinite(value)
    if not isinstance(value, str):
        return False
    v = value.strip()
    return bool(_DATE_KEY_RE.match(v) or _ISO_DATETIME_RE.match(v))


def _is_day_count(value: Any) -> bool:
    if isinstance(value, bool):
        return False
    if isinstance(value, str) and value.strip():
        try:
            value = float(value)
        except ValueError:
            return False
    return isinstance(value, (int, float)) and value >= 0


def _validate_rule(node: dict[str, Any], where: str) -> None:
    unknown = set(node) - {"type", "field", "operator", "value", "valueTo", "provider"}
    if unknown:
        raise BookOrbitError(f"{where}: unknown rule keys {sorted(unknown)}.")
    field, op = node.get("field"), node.get("operator")
    if not isinstance(field, str):
        raise BookOrbitError(f"{where}: rule 'field' must be a string.")
    custom = bool(_CUSTOM_FIELD_RE.match(field))
    if not custom and field not in FIELD_OPERATORS:
        raise BookOrbitError(
            f"{where}: unknown filter field {field!r}. Valid fields: "
            f"{', '.join(sorted(FIELD_OPERATORS))}, or custom:<id>."
        )
    allowed = CUSTOM_FIELD_OPERATORS if custom else FIELD_OPERATORS[field]
    if op not in allowed:
        raise BookOrbitError(
            f"{where}: operator {op!r} is not valid for {field!r}. "
            f"Valid operators: {', '.join(sorted(allowed))}."
        )
    if "provider" in node and field not in _COMMUNITY_RATING_FIELDS:
        raise BookOrbitError(f"{where}: 'provider' only applies to community rating fields.")

    value, value_to = node.get("value"), node.get("valueTo")
    if isinstance(value, list):
        if custom:
            raise BookOrbitError(f"{where}: custom field rules do not accept list values.")
        if not 1 <= len(value) <= RULE_LIST_VALUES_MAX:
            raise BookOrbitError(
                f"{where}: list values need 1 to {RULE_LIST_VALUES_MAX} items, got {len(value)}."
            )
        all_str = all(isinstance(v, str) and v for v in value)
        all_num = all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in value)
        if not (all_str or all_num):
            raise BookOrbitError(
                f"{where}: list values must be all non-empty strings or all numbers."
            )
    elif value is not None and (
        isinstance(value, bool) or not isinstance(value, (str, int, float))
    ):
        raise BookOrbitError(f"{where}: value must be a string, number, or list.")
    if value_to is not None and (
        isinstance(value_to, bool) or not isinstance(value_to, (str, int, float))
    ):
        raise BookOrbitError(f"{where}: valueTo must be a string or number.")
    if op in _SET_OPS and not isinstance(value, list):
        raise BookOrbitError(f"{where}: operator {op!r} needs a list value, e.g. ['Fantasy'].")

    if field in _DATE_VALUE_FIELDS and op in ("before", "after", "between"):
        if not _is_rule_date(value):
            raise BookOrbitError(f"{where}: {op!r} needs a date value (YYYY-MM-DD).")
        if op == "between" and not _is_rule_date(value_to):
            raise BookOrbitError(f"{where}: 'between' needs a date valueTo (YYYY-MM-DD).")
    if field in _DATE_VALUE_FIELDS and op == "moreThanAgo" and not _is_day_count(value):
        raise BookOrbitError(f"{where}: 'moreThanAgo' needs a non-negative day count.")


def validate_filter(node: dict[str, Any], *, _depth: int = 1, _where: str = "filter") -> None:
    """Check a filter tree against BookOrbit's rules; raise BookOrbitError on the
    first problem, naming where in the tree it is."""
    if not isinstance(node, dict) or node.get("type") != "group":
        raise BookOrbitError(f"{_where}: expected a group ({{'type': 'group', ...}}).")
    if _depth > FILTER_MAX_DEPTH:
        raise BookOrbitError(f"{_where}: groups nest at most {FILTER_MAX_DEPTH} deep.")
    unknown = set(node) - {"type", "join", "rules"}
    if unknown:
        raise BookOrbitError(f"{_where}: unknown group keys {sorted(unknown)}.")
    if node.get("join") not in ("AND", "OR"):
        raise BookOrbitError(f"{_where}: join must be 'AND' or 'OR'.")
    rules = node.get("rules")
    if not isinstance(rules, list) or not rules:
        raise BookOrbitError(f"{_where}: a group needs at least one rule.")
    for i, child in enumerate(rules):
        where = f"{_where}.rules[{i}]"
        kind = child.get("type") if isinstance(child, dict) else None
        if kind == "group":
            validate_filter(child, _depth=_depth + 1, _where=where)
        elif kind == "rule":
            _validate_rule(child, where)
        else:
            raise BookOrbitError(f"{where}: expected a rule or a group (missing 'type').")


def validate_sort(sort: list[dict[str, str]], *, collection_scoped: bool = False) -> None:
    """Check sort specs against BookOrbit's sort fields."""
    if len(sort) > SORT_SPECS_MAX:
        raise BookOrbitError(f"At most {SORT_SPECS_MAX} sort specs are allowed.")
    for i, spec in enumerate(sort):
        if not isinstance(spec, dict) or set(spec) - {"field", "dir"}:
            raise BookOrbitError(f"sort[{i}]: expected {{'field': ..., 'dir': 'asc'|'desc'}}.")
        field = spec.get("field")
        if not (field in SORT_FIELDS or (isinstance(field, str) and _CUSTOM_FIELD_RE.match(field))):
            raise BookOrbitError(
                f"sort[{i}]: unknown sort field {field!r}. Valid fields: "
                f"{', '.join(sorted(SORT_FIELDS))}, or custom:<id>."
            )
        if field in COLLECTION_SORT_FIELDS and not collection_scoped:
            raise BookOrbitError(f"sort[{i}]: {field!r} only works inside one collection.")
        if spec.get("dir") not in ("asc", "desc"):
            raise BookOrbitError(f"sort[{i}]: dir must be 'asc' or 'desc'.")


def build_book_query(
    *,
    filter: dict[str, Any] | None = None,
    sort: list[dict[str, str]] | None = None,
    q: str | None = None,
    page: int = 0,
    size: int = 50,
    collection_scoped: bool = False,
) -> dict[str, Any]:
    """Build and validate a BookOrbit `BookQuery` body.

    Pages are 0-based, `size` is 1..200, and `page * size` may not exceed
    1,000,000. `q` is BookOrbit's free-text search (max 200 characters).
    """
    if not 1 <= size <= QUERY_PAGE_SIZE_MAX:
        raise BookOrbitError(f"Page size must be 1 to {QUERY_PAGE_SIZE_MAX}, got {size}.")
    if page < 0:
        raise BookOrbitError(f"Page must be 0 or more, got {page}.")
    if page * size > QUERY_OFFSET_MAX:
        raise BookOrbitError(f"Too deep: page * size must be at most {QUERY_OFFSET_MAX}.")
    query: dict[str, Any] = {"pagination": {"page": page, "size": size}}
    if filter is not None:
        validate_filter(filter)
        query["filter"] = filter
    if sort:
        validate_sort(sort, collection_scoped=collection_scoped)
        query["sort"] = sort
    if q:
        if len(q) > 200:
            raise BookOrbitError("Search text (q) may be at most 200 characters.")
        query["q"] = q
    return query


class BookOrbitClient:
    """Thin wrapper over the BookOrbit REST API, authenticated with an API key.

    The key is sent as `X-Api-Key` on every request. There is no session to log
    in to or refresh: a 401 means the key itself was rejected.
    """

    def __init__(
        self,
        base_url: str,
        api_key: str | None,
        timeout: float = 60.0,
        retries: int = 0,
        backoff: float = 0.5,
    ):
        self._base_url = base_url
        self._api_key = api_key
        self._timeout = timeout
        self._retries = max(0, retries)
        self._backoff = backoff
        self._http = httpx.AsyncClient(base_url=base_url, timeout=timeout)

    # -- transport (retry + wrap httpx errors as BookOrbitError) --------------

    async def _send(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        """Send a request, retrying transient failures (timeouts, connection
        errors, 429/5xx) with exponential backoff, and translating persistent
        httpx transport/timeout failures into a clean BookOrbitError."""
        attempt = 0
        while True:
            try:
                resp = await self._http.request(method, path, **kwargs)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt < self._retries:
                    attempt += 1
                    log.warning(
                        "transient transport failure, retrying",
                        method=method,
                        path=path,
                        attempt=attempt,
                        error=str(exc),
                    )
                    await asyncio.sleep(self._backoff * (2 ** (attempt - 1)))
                    continue
                if isinstance(exc, httpx.TimeoutException):
                    raise BookOrbitError(
                        f"{method} {path} timed out after {self._timeout}s. Raise "
                        f"BOOKORBIT_TIMEOUT if this server is slow on large operations."
                    ) from exc
                raise BookOrbitError(
                    f"Could not reach BookOrbit at {self._base_url} ({method} {path}): {exc}"
                ) from exc

            if resp.status_code in _RETRYABLE_STATUS and attempt < self._retries:
                attempt += 1
                log.warning(
                    "transient HTTP error, retrying",
                    method=method,
                    path=path,
                    status=resp.status_code,
                    attempt=attempt,
                )
                await asyncio.sleep(self._backoff * (2 ** (attempt - 1)))
                continue
            return resp

    # -- auth ----------------------------------------------------------------

    def auth_headers(self) -> dict[str, str]:
        """Headers that authenticate a request, for calls that bypass `request()`
        (e.g. streaming). Raises if no API key is configured."""
        if not self._api_key:
            raise BookOrbitError(
                "BOOKORBIT_API_KEY must be set in the environment for the BookOrbit "
                "MCP server to authenticate. Create a key in BookOrbit under "
                "Settings > You > API keys."
            )
        return {"X-Api-Key": self._api_key}

    # -- requests --------------------------------------------------------------

    async def request(self, method: str, path: str, **kwargs: Any) -> Any:
        headers = {**kwargs.pop("headers", {}), **self.auth_headers()}
        resp = await self._send(method, path, headers=headers, **kwargs)

        if resp.status_code >= 400:
            log.warning("bookorbit api error", method=method, path=path, status=resp.status_code)
            raise _api_error(method, path, resp)

        log.debug("bookorbit request", method=method, path=path, status=resp.status_code)
        if resp.status_code == 204 or not resp.content:
            return None
        ctype = resp.headers.get("content-type", "")
        return resp.json() if "application/json" in ctype else resp.text

    async def get(self, path: str, **kw: Any) -> Any:
        return await self.request("GET", path, **kw)

    async def post(self, path: str, **kw: Any) -> Any:
        return await self.request("POST", path, **kw)

    async def put(self, path: str, **kw: Any) -> Any:
        return await self.request("PUT", path, **kw)

    async def patch(self, path: str, **kw: Any) -> Any:
        return await self.request("PATCH", path, **kw)

    async def delete(self, path: str, **kw: Any) -> Any:
        return await self.request("DELETE", path, **kw)

    # -- book queries ----------------------------------------------------------

    async def query_books(
        self,
        query: dict[str, Any],
        *,
        library_id: int | None = None,
        collection_id: int | None = None,
        smart_scope_id: int | None = None,
    ) -> dict[str, Any]:
        """Run one `BookQuery` and return the `BooksPage` (`items`, `total`, `page`,
        `size`). Scope it to one library, collection or smart scope, or none (all
        books the key can see). Build `query` with `build_book_query`, which
        validates it: the server answers a malformed query with a bare 400."""
        scopes = [x for x in (library_id, collection_id, smart_scope_id) if x is not None]
        if len(scopes) > 1:
            raise BookOrbitError(
                "Scope a query to one library, collection or smart scope, not several."
            )
        if library_id is not None:
            path = f"/api/v1/libraries/{library_id}/books"
        elif collection_id is not None:
            path = f"/api/v1/collections/{collection_id}/books/query"
        elif smart_scope_id is not None:
            path = f"/api/v1/smart-scopes/{smart_scope_id}/books/query"
        else:
            path = "/api/v1/books/query"
        return await self.post(path, json=query)

    async def iter_book_pages(
        self,
        *,
        max_books: int,
        filter: dict[str, Any] | None = None,
        sort: list[dict[str, str]] | None = None,
        q: str | None = None,
        library_id: int | None = None,
        collection_id: int | None = None,
        page_size: int = QUERY_PAGE_SIZE_MAX,
        ctx: Context | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Page through a query, yielding each `BooksPage` in order.

        Stops after `max_books` books (the last page is trimmed to fit) or when the
        results run out, so a caller never pulls an unbounded library into memory.
        A caller that needs to know whether it saw everything compares the books it
        received with `total` on any page. Reports progress to `ctx` per page.
        """
        if max_books < 1:
            raise BookOrbitError("max_books must be at least 1.")
        size = min(page_size, max_books)
        seen = 0
        page = 0
        while seen < max_books:
            query = build_book_query(
                filter=filter,
                sort=sort,
                q=q,
                page=page,
                size=size,
                collection_scoped=collection_id is not None,
            )
            result = await self.query_books(
                query, library_id=library_id, collection_id=collection_id
            )
            items = result.get("items") or []
            total = int(result.get("total") or 0)
            items = items[: max_books - seen]
            seen += len(items)
            if ctx is not None:
                await ctx.report_progress(progress=seen, total=min(total, max_books))
            yield {**result, "items": items}
            if not items or seen >= total or (page + 1) * size > QUERY_OFFSET_MAX:
                return
            page += 1

    async def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        await self._http.aclose()


client = BookOrbitClient(
    BASE_URL,
    API_KEY,
    timeout=TIMEOUT,
    retries=RETRIES,
    backoff=BACKOFF,
)


# --- Helpers ----------------------------------------------------------------


class BookCardSummary(BaseModel):
    """Trimmed view of a BookOrbit `BookCard` (one item of a `BooksPage`)."""

    id: int
    title: str | None = None
    authors: list[str] = []
    series: str | None = None
    seriesIndex: str | None = None
    readStatus: str | None = None
    rating: float | None = None
    readingProgress: float | None = None
    genres: list[str] = []
    tags: list[str] = []
    formats: list[str] = []
    publishedYear: int | None = None
    libraryId: int | None = None


def _summarize_card(card: dict[str, Any]) -> BookCardSummary:
    """Trim a BookOrbit `BookCard` down to the fields most useful in a list view.

    A card's `readStatus` is an object (`{status, source, startedAt, ...}`) or null;
    the summary keeps just its `status`. `formats` lists each distinct file format,
    primary file first.
    """
    status = card.get("readStatus")
    formats: list[str] = []
    files = [f for f in card.get("files") or [] if isinstance(f, dict)]
    for f in sorted(files, key=lambda f: f.get("role") != "primary"):
        fmt = f.get("format")
        if fmt and fmt not in formats:
            formats.append(fmt)
    series_index = card.get("seriesIndex")
    return BookCardSummary(
        id=card["id"],
        title=card.get("title"),
        authors=[a for a in card.get("authors") or [] if isinstance(a, str)],
        series=card.get("seriesName"),
        seriesIndex=str(series_index) if series_index is not None else None,
        readStatus=status.get("status") if isinstance(status, dict) else None,
        rating=card.get("rating"),
        readingProgress=card.get("readingProgress"),
        genres=card.get("genres") or [],
        tags=card.get("tags") or [],
        formats=formats,
        publishedYear=card.get("publishedYear"),
        libraryId=card.get("libraryId"),
    )


class SearchResult(BaseModel):
    """Paginated result envelope for the book-listing tools."""

    total: int
    limit: int
    offset: int
    books: list[BookCardSummary]


async def _fetch_window(
    fetch: Callable[[int, int], Awaitable[dict[str, Any]]],
    *,
    offset: int,
    limit: int,
    max_page_size: int,
    items_key: str = "items",
    ctx: Context | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """Fetch items [offset, offset + limit) from a 0-based paged endpoint.

    `fetch(page, size)` returns one page carrying `items_key` and `total`. Uses the
    fewest pages that cover the window (an offset that is not a multiple of the page
    size costs one extra page). Returns (items, total).
    """
    if limit < 1:
        raise BookOrbitError("limit must be at least 1.")
    if offset < 0:
        raise BookOrbitError("offset must be 0 or more.")
    size = min(max_page_size, limit)
    first, last = offset // size, (offset + limit - 1) // size
    items: list[dict[str, Any]] = []
    total = 0
    for page in range(first, last + 1):
        result = await fetch(page, size)
        batch = result.get(items_key) or []
        total = int(result.get("total") or 0)
        items.extend(batch)
        if ctx is not None:
            await ctx.report_progress(progress=page - first + 1, total=last - first + 1)
        if len(batch) < size:
            break
    start = offset - first * size
    return items[start : start + limit], total


async def _books_window(
    *,
    offset: int,
    limit: int,
    filter: dict[str, Any] | None = None,
    sort: list[dict[str, str]] | None = None,
    q: str | None = None,
    library_id: int | None = None,
    collection_id: int | None = None,
    smart_scope_id: int | None = None,
    ctx: Context | None = None,
) -> tuple[list[dict[str, Any]], int]:
    """A window of BookCards from a (validated) book query; returns (cards, total)."""

    async def fetch(page: int, size: int) -> dict[str, Any]:
        query = build_book_query(
            filter=filter,
            sort=sort,
            q=q,
            page=page,
            size=size,
            collection_scoped=collection_id is not None,
        )
        return await client.query_books(
            query,
            library_id=library_id,
            collection_id=collection_id,
            smart_scope_id=smart_scope_id,
        )

    return await _fetch_window(
        fetch, offset=offset, limit=limit, max_page_size=QUERY_PAGE_SIZE_MAX, ctx=ctx
    )


async def _names_by_id(path: str, ids: list[int], what: str, lister: str) -> list[str]:
    """Map library or collection ids to names. BookOrbit's `library` and `collection`
    filter rules match by name, and an id silently matches nothing."""
    rows = await client.get(path) or []
    names: dict[int, str] = {
        r["id"]: str(r["name"]) for r in rows if isinstance(r, dict) and r.get("name")
    }
    unknown = [i for i in ids if i not in names]
    if unknown:
        raise BookOrbitError(f"Unknown {what} id(s): {unknown}. Use {lister} to find ids.")
    return [names[i] for i in ids]


# search_books `missing` field -> the BookOrbit rule that is true when it is empty.
_MISSING_RULES: dict[str, dict[str, Any]] = {
    "tags": rule("tag", "isEmpty"),
    "genres": rule("genre", "isEmpty"),
    "authors": rule("author", "isEmpty"),
    "collections": rule("collection", "isEmpty"),
    "series": rule("series", "isEmpty"),
    "description": rule("description", "isEmpty"),
    "isbn": rule("isbn", "isEmpty"),
    "publisher": rule("publisher", "isEmpty"),
    "language": rule("language", "isEmpty"),
    "pageCount": rule("pageCount", "isEmpty"),
    "publishedDate": rule("publishedDate", "isEmpty"),
    "cover": rule("cover", "isMissing"),
    "rating": rule("rating", "isEmpty"),
    "communityRating": rule("communityRating", "isEmpty", provider="any"),
    "amazonRating": rule("communityRating", "isEmpty", provider="amazon"),
    "goodreadsRating": rule("communityRating", "isEmpty", provider="goodreads"),
    "googleRating": rule("communityRating", "isEmpty", provider="google"),
    "hardcoverRating": rule("communityRating", "isEmpty", provider="hardcover"),
}

_SEARCH_FILTER_KEYS = (
    "tags",
    "tags_mode",
    "genres",
    "genres_mode",
    "authors",
    "series",
    "collection_ids",
    "library_ids",
    "read_status",
    "missing",
    "missing_mode",
    "rules",
)


def _mode(filters: dict[str, Any], key: str) -> str:
    mode = filters.get(key, "any")
    if mode not in ("any", "all"):
        raise BookOrbitError(f"{key} must be 'any' or 'all', got {mode!r}.")
    return str(mode)


async def _search_filter(filters: dict[str, Any]) -> dict[str, Any] | None:
    """Translate search_books `filters` into one BookOrbit filter group (or None)."""
    unknown = sorted(set(filters) - set(_SEARCH_FILTER_KEYS))
    if unknown:
        raise BookOrbitError(
            f"Unknown filter key(s): {', '.join(unknown)}. Valid: {', '.join(_SEARCH_FILTER_KEYS)}."
        )
    rules: list[dict[str, Any]] = []
    if tags := filters.get("tags"):
        op = "includesAll" if _mode(filters, "tags_mode") == "all" else "includesAny"
        rules.append(rule("tag", op, list(tags)))
    if genres := filters.get("genres"):
        op = "includesAll" if _mode(filters, "genres_mode") == "all" else "includesAny"
        rules.append(rule("genre", op, list(genres)))
    if authors := filters.get("authors"):
        rules.append(rule("author", "includesAny", list(authors)))
    if series := filters.get("series"):
        rules.append(rule("series", "includesAny", list(series)))
    if collection_ids := filters.get("collection_ids"):
        names = await _names_by_id(
            "/api/v1/collections", list(collection_ids), "collection", "list_collections"
        )
        rules.append(rule("collection", "includesAny", names))
    if library_ids := filters.get("library_ids"):
        names = await _names_by_id(
            "/api/v1/libraries", list(library_ids), "library", "list_libraries"
        )
        rules.append(rule("library", "includesAny", names))
    if status := filters.get("read_status"):
        statuses = [status] if isinstance(status, str) else list(status)
        bad = [s for s in statuses if s not in READ_STATUSES]
        if bad:
            raise BookOrbitError(
                f"Unknown read_status {bad}. Valid: {', '.join(READ_STATUSES)} "
                f"('unread' also matches books with no status)."
            )
        rules.append(rule("readStatus", "includesAny", statuses))
    if missing := filters.get("missing"):
        bad = sorted(set(missing) - set(_MISSING_RULES))
        if bad:
            raise BookOrbitError(
                f"Unknown missing field(s): {', '.join(bad)}. Valid: {', '.join(_MISSING_RULES)}."
            )
        empties = [dict(_MISSING_RULES[f]) for f in missing]
        if filters.get("missing_mode", "all") not in ("any", "all"):
            raise BookOrbitError("missing_mode must be 'any' or 'all'.")
        if len(empties) == 1:
            rules.extend(empties)
        else:
            rules.append(
                any_of(*empties) if filters.get("missing_mode") == "any" else all_of(*empties)
            )
    if raw := filters.get("rules"):
        rules.append(raw)
    if not rules:
        return None
    combined = all_of(*rules)
    validate_filter(combined)
    return combined


def _sort_spec(sort: str, order: str) -> list[dict[str, str]]:
    if order not in ("asc", "desc"):
        raise BookOrbitError("order must be 'asc' or 'desc'.")
    return [sort_by(sort, order)]  # type: ignore[arg-type]


# Goodreads ids are pasted both bare ("171712768") and slugged, as in Goodreads URLs
# ("23463279-designing-data-intensive-applications"). BookOrbit only strips whitespace
# from provider ids, so writes reduce them to the bare id here.
_GOODREADS_ID_RE = re.compile(r"^\s*(\d+)(?:-.*)?\s*$")


def _normalize_goodreads_id(value: Any) -> Any:
    """Reduce a Goodreads id to its bare numeric form, leaving non-numeric values as-is."""
    if not isinstance(value, str):
        return value
    m = _GOODREADS_ID_RE.match(value)
    return m.group(1) if m else value.strip()


def _normalize_metadata(meta: dict) -> dict:
    """Copy of a metadata patch with identifier fields normalized on write."""
    out = dict(meta)
    if out.get("goodreadsId") is not None:
        out["goodreadsId"] = _normalize_goodreads_id(out["goodreadsId"])
    return out


def _card_status(card: dict) -> str | None:
    status = card.get("readStatus")
    return status.get("status") if isinstance(status, dict) else None


# export_library columns, read from a BookOrbit `BookCard`.
_EXPORT_FIELDS: dict[str, Any] = {
    "id": lambda c: c.get("id"),
    "title": lambda c: c.get("title"),
    "subtitle": lambda c: c.get("subtitle"),
    "authors": lambda c: list(c.get("authors") or []),
    "series": lambda c: c.get("seriesName"),
    "seriesIndex": lambda c: c.get("seriesIndex"),
    "publisher": lambda c: c.get("publisher"),
    "publishedDate": lambda c: c.get("publishedDate"),
    "publishedYear": lambda c: c.get("publishedYear"),
    "language": lambda c: c.get("language"),
    "pageCount": lambda c: c.get("pageCount"),
    "isbn13": lambda c: c.get("isbn13"),
    "hardcoverId": lambda c: c.get("hardcoverId"),
    "genres": lambda c: list(c.get("genres") or []),
    "tags": lambda c: list(c.get("tags") or []),
    "narrators": lambda c: list(c.get("narrators") or []),
    "rating": lambda c: c.get("rating"),
    "readStatus": _card_status,
    "readingProgress": lambda c: c.get("readingProgress"),
    "formats": lambda c: _summarize_card(c).formats,
    "addedAt": lambda c: c.get("addedAt"),
    "metadataScore": lambda c: c.get("metadataScore"),
    "lockedFields": lambda c: list(c.get("lockedFields") or []),
    "libraryId": lambda c: c.get("libraryId"),
}
_EXPORT_DEFAULT_FIELDS = [
    "id",
    "title",
    "authors",
    "series",
    "readStatus",
    "rating",
    "genres",
    "tags",
]
EXPORT_LIMIT_MAX = 5000


# --- Metadata writes (BookOrbit v3.8.0 PATCH /books/:id/metadata) ------------
#
# PATCH semantics: a field you send is written, a field you omit is left alone, and
# `null` clears a field. List fields (authors, genres, tags) are replaced whole.
# Writing a field that is locked on the book is rejected by the server.

# Fields UpdateBookMetadataDto accepts; anything else is a 400.
METADATA_FIELDS = frozenset(
    (
        "title",
        "subtitle",
        "description",
        "publisher",
        "publishedDate",
        "publishedYear",
        "language",
        "pageCount",
        "seriesName",
        "seriesIndex",
        "seriesMemberships",
        "isbn10",
        "isbn13",
        "rating",
        "communityRatings",
        "authors",
        "genres",
        "tags",
        "googleBooksId",
        "goodreadsId",
        "amazonId",
        "hardcoverId",
        "hardcoverEditionId",
        "openLibraryId",
        "itunesId",
        "audibleId",
        "librofmId",
        "koboId",
        "comicvineId",
        "ranobedbId",
        "lubimyczytacId",
        "aladinId",
        "audioMetadata",
        "comicMetadata",
        "customMetadata",
        "externalProviderIds",
        "externalProviderLinks",
    )
)
# List fields are cleared with [] rather than null.
_LIST_METADATA_FIELDS = frozenset(("authors", "genres", "tags"))
# Nested objects can't be cleared as a whole; edit their parts instead.
_UNCLEARABLE_METADATA_FIELDS = frozenset(
    (
        "audioMetadata",
        "comicMetadata",
        "customMetadata",
        "externalProviderIds",
        "externalProviderLinks",
    )
)
CLEARABLE_METADATA_FIELDS = METADATA_FIELDS - _UNCLEARABLE_METADATA_FIELDS
# BookLore-era names and their BookOrbit replacements, for helpful errors.
_RENAMED_FIELDS = {
    "categories": "genres",
    "seriesNumber": "seriesIndex",
    "googleId": "googleBooksId",
    "asin": "amazonId",
    "personalRating": "rating (or set_personal_rating)",
    "amazonRating": "communityRatings",
    "goodreadsRating": "communityRatings",
}

# Fields that can be locked against metadata refreshes (BOOK_METADATA_LOCK_FIELDS).
METADATA_LOCK_FIELDS = (
    "title",
    "subtitle",
    "authors",
    "description",
    "publisher",
    "publishedYear",
    "language",
    "pageCount",
    "seriesName",
    "seriesIndex",
    "isbn13",
    "isbn10",
    "genres",
    "tags",
    "rating",
    "communityRating",
    "narrators",
    "durationSeconds",
    "abridged",
    "chapters",
    "googleBooksId",
    "goodreadsId",
    "amazonId",
    "hardcoverId",
    "hardcoverEditionId",
    "openLibraryId",
    "itunesId",
    "audibleId",
    "librofmId",
    "koboId",
    "comicvineId",
    "ranobedbId",
    "lubimyczytacId",
    "aladinId",
    "comicIssueNumber",
    "comicVolumeName",
    "comicStoryArcs",
    "comicPencillers",
    "comicInkers",
    "comicColorists",
    "comicLetterers",
    "comicCoverArtists",
    "comicCharacters",
    "comicTeams",
    "comicLocations",
    "cover",
    "audioCover",
)

_DATE_INPUT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$|^\d{4}-\d{2}-\d{2}T.+$")


def _unknown_fields_error(kind: str, bad: list[str], valid: Any) -> BookOrbitError:
    hints = [f"{b} -> {_RENAMED_FIELDS[b]}" for b in bad if b in _RENAMED_FIELDS]
    hint = f" Renamed in BookOrbit: {'; '.join(hints)}." if hints else ""
    return BookOrbitError(
        f"Unknown {kind}: {', '.join(bad)}.{hint} Valid: {', '.join(sorted(valid))}."
    )


def _metadata_body(
    metadata: dict[str, Any] | None, clear_fields: list[str] | None = None
) -> dict[str, Any]:
    """Build a PATCH /books/:id/metadata body: the given fields plus a clearing value
    (null, or [] for lists) for each of `clear_fields`."""
    metadata = dict(metadata or {})
    bad = sorted(set(metadata) - METADATA_FIELDS)
    if bad:
        raise _unknown_fields_error("metadata field(s)", bad, METADATA_FIELDS)
    clear = list(clear_fields or [])
    bad = sorted(set(clear) - CLEARABLE_METADATA_FIELDS)
    if bad:
        raise _unknown_fields_error("clearable field(s)", bad, CLEARABLE_METADATA_FIELDS)
    both = sorted(set(clear) & set(metadata))
    if both:
        raise BookOrbitError(f"Field(s) both set and cleared: {', '.join(both)}.")
    body = _normalize_metadata(metadata)
    for field in clear:
        body[field] = [] if field in _LIST_METADATA_FIELDS else None
    return body


async def _bulk_edit(
    book_ids: list[int] | None,
    field: Literal["tags", "genres"],
    mode: str,
    values: list[str],
    *,
    selection: dict[str, Any] | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> dict[str, Any]:
    """Add or remove tag/genre names on books (explicit ids or a selection) with
    POST /books/bulk-edit-metadata, which skips books where that field is locked.
    Returns {book_ids | matched, updated_books, skipped_locked}, or a dry run."""
    values = [v for v in values if isinstance(v, str) and v.strip()]
    if not values:
        raise BookOrbitError(f"Pass at least one {field[:-1]} name.")
    target = await _bulk_target(
        book_ids,
        selection,
        dry_run=dry_run,
        expected_count=expected_count,
        action=f"{mode} {field} {values}",
    )
    if target.dry_run is not None:
        return target.dry_run
    result = await client.post(
        "/api/v1/books/bulk-edit-metadata",
        json={**target.body(), "fields": {field: {"mode": mode, "values": values}}},
    )
    field_result = ((result or {}).get("fields") or {}).get(field) or {}
    who: dict[str, Any] = (
        {"matched": target.matched} if target.selection else {"book_ids": target.book_ids}
    )
    return {
        **who,
        "updated_books": (result or {}).get("updatedBooks", 0),
        "skipped_locked": field_result.get("skippedLocked", 0),
    }


_PATCH_KEYS = ("tags", "genres", "narrators", "metadata", "clear_fields")
# Patch keys that merge names into a list field: {"add": [...], "remove": [...]}.
_MERGE_LIST_FIELDS = ("tags", "genres", "narrators")
# Fields POST /books/bulk-edit-metadata can set on many books in one call.
_BULK_SCALAR_FIELDS = ("seriesName", "publisher", "language", "publishedYear")
_BULK_LIST_FIELDS = ("authors", "genres", "tags", "narrators")
# Fields only bulk edit writes: PATCH /books/:id/metadata has no top-level `narrators`
# (they sit inside audioMetadata there).
_BULK_ONLY_FIELDS = ("narrators",)
# Keys of one BookSeriesMembershipDto.
_SERIES_MEMBERSHIP_KEYS = frozenset(("seriesName", "seriesIndex", "expectedBookCount"))
# Book ids per bulk-edit call.
BULK_CHUNK_SIZE = 500


def _series_memberships(value: Any) -> list[dict[str, Any]]:
    """Validate a seriesMemberships list (null clears, like [])."""
    if value is None:
        return []
    if not isinstance(value, list):
        raise BookOrbitError(
            'seriesMemberships takes a list of {"seriesName": str, "seriesIndex": str, '
            '"expectedBookCount": int}.'
        )
    for i, m in enumerate(value):
        if not isinstance(m, dict):
            raise BookOrbitError(f"seriesMemberships[{i}] must be an object.")
        bad = sorted(set(m) - _SERIES_MEMBERSHIP_KEYS)
        if bad:
            raise _unknown_fields_error(
                f"seriesMemberships[{i}] key(s)", bad, _SERIES_MEMBERSHIP_KEYS
            )
        name = m.get("seriesName")
        if not isinstance(name, str) or not name.strip():
            raise BookOrbitError(f"seriesMemberships[{i}] needs a seriesName.")
        index = m.get("seriesIndex")
        if index is not None and not isinstance(index, str):
            raise BookOrbitError(f'seriesMemberships[{i}].seriesIndex is a string, e.g. "1".')
        count = m.get("expectedBookCount")
        if count is not None and (type(count) is not int or count < 1):
            raise BookOrbitError(
                f"seriesMemberships[{i}].expectedBookCount must be a positive integer."
            )
    return value


def _bulk_edit_plan(patch: dict) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Split a bulk_update_metadata patch into bulk-edit `fields` payloads (each
    applied to many books in one call) and the PATCH body for the remaining fields,
    which BookOrbit can only write one book at a time.

    A patch may hold:
      - tags / genres / narrators: {"add": [...], "remove": [...]} — merges.
      - metadata: {field: value, ...} — any update_book_metadata field, plus
        `narrators` (replaces the list).
      - clear_fields: [field, ...] — fields to empty.
    """
    if not isinstance(patch, dict) or not patch:
        raise BookOrbitError(
            "A patch needs at least one of: tags, genres, narrators, metadata, clear_fields."
        )
    bad = sorted(set(patch) - set(_PATCH_KEYS))
    if bad:
        raise _unknown_fields_error("patch key(s)", bad, _PATCH_KEYS)
    metadata = dict(patch.get("metadata") or {})
    clear = list(patch.get("clear_fields") or [])
    bulk_only: dict[str, Any] = {}
    for field in _BULK_ONLY_FIELDS:
        if field in metadata and field in clear:
            raise BookOrbitError(f"Field(s) both set and cleared: {field}.")
        if field in metadata:
            bulk_only[field] = metadata.pop(field)
        elif field in clear:
            clear.remove(field)
            bulk_only[field] = []
    body = _metadata_body(metadata, clear)
    body.update(bulk_only)

    merge: dict[str, Any] = {}  # add + replace + scalar sets: one call
    remove: dict[str, Any] = {}  # removals: a second call (one mode per field per call)
    for field in _MERGE_LIST_FIELDS:
        ops = patch.get(field)
        if ops is None:
            continue
        if not isinstance(ops, dict) or set(ops) - {"add", "remove"}:
            raise BookOrbitError(f'"{field}" takes {{"add": [...], "remove": [...]}}.')
        for mode, target in (("add", merge), ("remove", remove)):
            values = [v for v in ops.get(mode) or [] if isinstance(v, str) and v.strip()]
            if values:
                target[field] = {"mode": mode, "values": values}
    for field in _BULK_LIST_FIELDS:
        if field in body:
            if field in merge or field in remove:
                raise BookOrbitError(f"'{field}' is both replaced and merged in one patch.")
            values = body.pop(field)
            if not isinstance(values, list) or not all(isinstance(v, str) for v in values):
                raise BookOrbitError(f"'{field}' takes a list of names.")
            merge[field] = {"mode": "replace", "values": values}
    if "seriesMemberships" in body:
        if "seriesName" in body:
            raise BookOrbitError(
                "Set seriesName or seriesMemberships in one patch, not both: memberships "
                "replace every series the book is in."
            )
        merge["seriesMemberships"] = _series_memberships(body.pop("seriesMemberships"))
    for field in _BULK_SCALAR_FIELDS:
        if field in body:
            merge[field] = {"value": body.pop(field)}
    payloads = [p for p in (merge, remove) if p]
    if not payloads and not body:
        raise BookOrbitError("The patch changes nothing.")
    return payloads, body


async def _apply_bulk_patch(
    book_ids: list[int], patch: dict
) -> tuple[list[int], list[dict], Counter[str]]:
    """Apply one patch to many books. Returns (updated ids, failures, skipped-locked
    counts per field). A failed bulk call fails every book in it."""
    payloads, body = _bulk_edit_plan(patch)
    skipped: Counter[str] = Counter()
    try:
        for fields in payloads:
            for i in range(0, len(book_ids), BULK_CHUNK_SIZE):
                result = await client.post(
                    "/api/v1/books/bulk-edit-metadata",
                    json={"bookIds": book_ids[i : i + BULK_CHUNK_SIZE], "fields": fields},
                )
                for field, r in ((result or {}).get("fields") or {}).items():
                    skipped[field] += int((r or {}).get("skippedLocked") or 0)
    except BookOrbitError as exc:
        return [], [{"book_id": b, "error": str(exc)} for b in book_ids], skipped
    if not body:
        return list(book_ids), [], skipped
    updated: list[int] = []
    failed: list[dict] = []
    for book_id in book_ids:
        try:
            await client.patch(f"/api/v1/books/{book_id}/metadata", json=body)
            updated.append(book_id)
        except BookOrbitError as exc:
            failed.append({"book_id": book_id, "error": str(exc)})
    return updated, failed, skipped


# --- Query selections for bulk writes ---------------------------------------
#
# Every BookOrbit bulk endpoint takes either `bookIds` or `query: {libraryId, filter,
# q}` ("all books matching"), which the server resolves to ids itself. A selection
# can reach thousands of real books, so a selection write is two steps: a dry run
# (the default) returns the match count and a sample, and the write only goes ahead
# with dry_run=False and `expected_count` equal to the current count.

_SELECTION_KEYS = ("query", "filters", "library_id", "all")
SELECTION_SAMPLE_SIZE = 10
# Most books a selection is resolved to client-side, when one server-side resolution
# is not enough (a patch that needs several bulk calls).
SELECTION_RESOLVE_MAX = 20_000


class Selection(BaseModel):
    """A validated "all books matching" selection."""

    q: str | None = None
    filter: dict[str, Any] | None = None
    library_id: int | None = None

    def server_query(self) -> dict[str, Any]:
        """The `query` object of a BookOrbit bulk request (BulkQuerySelectionDto)."""
        out: dict[str, Any] = {}
        if self.library_id is not None:
            out["libraryId"] = self.library_id
        if self.filter is not None:
            out["filter"] = self.filter
        if self.q:
            out["q"] = self.q
        return out

    async def window(self, limit: int) -> tuple[list[dict[str, Any]], int]:
        return await _books_window(
            offset=0,
            limit=limit,
            filter=self.filter,
            q=self.q,
            library_id=self.library_id,
            sort=[sort_by("title")],
        )

    async def count(self) -> int:
        return (await self.window(1))[1]

    async def resolve_ids(self, expected: int, ctx: Context | None = None) -> list[int]:
        """Every matching book id, for writes that need a fixed set of books."""
        if expected > SELECTION_RESOLVE_MAX:
            raise BookOrbitError(
                f"This write needs the {expected} matching books listed one by one, which is "
                f"capped at {SELECTION_RESOLVE_MAX}. Narrow the selection or split the patch "
                "into one call per change."
            )
        ids: list[int] = []
        async for page in client.iter_book_pages(
            max_books=expected + 1,
            filter=self.filter,
            q=self.q,
            library_id=self.library_id,
            sort=[sort_by("title")],
            ctx=ctx,
        ):
            ids += [c["id"] for c in page.get("items") or [] if isinstance(c.get("id"), int)]
        return list(dict.fromkeys(ids))


async def _parse_selection(selection: dict[str, Any]) -> Selection:
    """Validate a tool's `selection` argument: search_books `query` / `filters`,
    `library_id`, or {"all": true} for every book the key can see."""
    if not isinstance(selection, dict) or not selection:
        raise BookOrbitError(
            'selection takes {"query": str, "filters": {...}, "library_id": int} '
            '(any of them) or {"all": true}.'
        )
    unknown = sorted(set(selection) - set(_SELECTION_KEYS))
    if unknown:
        raise BookOrbitError(
            f"Unknown selection key(s): {', '.join(unknown)}. Valid: {', '.join(_SELECTION_KEYS)}."
        )
    q = selection.get("query") or None
    if q is not None and not isinstance(q, str):
        raise BookOrbitError("selection.query must be a string.")
    library_id = selection.get("library_id")
    if library_id is not None and (
        not isinstance(library_id, int) or isinstance(library_id, bool) or library_id < 1
    ):
        raise BookOrbitError("selection.library_id must be a positive integer.")
    flt = await _search_filter(selection.get("filters") or {})
    everything = selection.get("all")
    if everything not in (None, True, False):
        raise BookOrbitError("selection.all must be true or false.")
    narrowed = q is not None or flt is not None or library_id is not None
    if everything and narrowed:
        raise BookOrbitError("selection.all can't be combined with query, filters or library_id.")
    if not everything and not narrowed:
        raise BookOrbitError(
            "This selection matches every book. Pass query, filters or library_id to narrow "
            'it, or {"all": true} if every book is really meant.'
        )
    return Selection(q=q, filter=flt, library_id=library_id)


class Target(BaseModel):
    """Where a bulk write goes: explicit ids, or a confirmed selection. `dry_run` is
    set (and the write must not happen) when the caller only asked for a preview."""

    book_ids: list[int] | None = None
    selection: Selection | None = None
    matched: int = 0
    dry_run: dict[str, Any] | None = None

    def body(self) -> dict[str, Any]:
        if self.selection is not None:
            return {"query": self.selection.server_query()}
        return {"bookIds": list(self.book_ids or [])}


async def _bulk_target(
    book_ids: list[int] | None,
    selection: dict[str, Any] | None,
    *,
    dry_run: bool,
    expected_count: int | None,
    action: str,
) -> Target:
    """Resolve a bulk tool's target. With `book_ids`, write to exactly those. With a
    `selection`, a dry run returns the count and a sample; a write needs
    `expected_count` equal to the number of books matching right now."""
    if book_ids and selection:
        raise BookOrbitError("Pass book_ids or selection, not both.")
    if not selection:
        if not book_ids:
            raise BookOrbitError("Pass at least one book id, or a selection.")
        return Target(book_ids=list(book_ids), matched=len(book_ids))

    sel = await _parse_selection(selection)
    if dry_run:
        cards, total = await sel.window(SELECTION_SAMPLE_SIZE)
        preview: dict[str, Any] = {
            "dry_run": True,
            "action": action,
            "matched": total,
            "sample": [
                {"id": s.id, "title": s.title, "authors": s.authors}
                for s in map(_summarize_card, cards)
            ],
        }
        preview["next_step"] = (
            "Nothing matches; nothing would change."
            if total == 0
            else f"To apply, call again with dry_run=false and expected_count={total}."
        )
        return Target(selection=sel, matched=total, dry_run=preview)

    if expected_count is None or isinstance(expected_count, bool):
        raise BookOrbitError(
            "A selection write needs expected_count: run it with dry_run=true first and "
            "pass the `matched` count it reports."
        )
    total = await sel.count()
    if total != expected_count:
        raise BookOrbitError(
            f"The selection now matches {total} books, not {expected_count}; nothing was "
            "written. Run the dry run again and check the books before applying."
        )
    if total == 0:
        raise BookOrbitError("The selection matches no books; nothing to write.")
    return Target(selection=sel, matched=total)


# --- MCP server -------------------------------------------------------------


@asynccontextmanager
async def lifespan(_server: FastMCP) -> AsyncIterator[None]:
    """Close the shared HTTP client when the server shuts down."""
    try:
        yield
    finally:
        await client.close()


mcp = FastMCP(
    name="bookorbit",
    lifespan=lifespan,
    instructions=(
        "Tools for a self-hosted BookOrbit library. Book, collection and library IDs "
        "are not guessable: use list_books / search_books, list_collections and "
        "list_libraries to discover them before calling tools that take an ID. The "
        "listing tools return trimmed summaries; call get_book for the full record, "
        "including the file ids that reading-progress tools need."
    ),
)


# ---- Read tools ------------------------------------------------------------


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "List / search books"}
)
async def list_books(query: str = "", limit: int = 25) -> list[BookCardSummary]:
    """List books, optionally matching a free-text `query` (BookOrbit's own search over
    title, authors, series, ISBN and more). Returns up to `limit` (max 200) trimmed
    summaries sorted by title. For filters, sorting or paging use search_books; for
    one book's full record use get_book."""
    cards, _ = await _books_window(
        offset=0,
        limit=max(1, min(limit, QUERY_PAGE_SIZE_MAX)),
        q=query or None,
        sort=[sort_by("relevance", "desc")] if query else [sort_by("title")],
    )
    return [_summarize_card(c) for c in cards]


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Get book details"})
async def get_book(book_id: int, with_description: bool = True) -> dict:
    """Fetch one book's full record by ID: metadata, authors, genres, tags, series,
    files (with file ids), collections, provider ids/links, community ratings, locked
    fields, your read status, rating and note. Set with_description=False to drop the
    (often long) description. Find ids with list_books / search_books."""
    book = await client.get(f"/api/v1/books/{book_id}")
    if not with_description and isinstance(book, dict):
        book.pop("description", None)
    return book


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "List collections"})
async def list_collections() -> list[dict]:
    """List the collections you can see (yours and public ones): id, name,
    description, book count, and whether it's public or yours. Use
    get_collection_books to see the books in one."""
    rows = await client.get("/api/v1/collections") or []
    return [
        {
            "id": c.get("id"),
            "name": c.get("name"),
            "description": c.get("description"),
            "book_count": c.get("bookCount"),
            "is_public": c.get("isPublic"),
            "is_owner": c.get("isOwner"),
        }
        for c in rows
        if isinstance(c, dict)
    ]


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Get books in a collection"}
)
async def get_collection_books(
    collection_id: int,
    sort: str = "collectionOrder",
    order: Literal["asc", "desc"] = "asc",
    limit: int = 50,
    offset: int = 0,
) -> SearchResult:
    """List the books in a collection as trimmed summaries, paginated. Sorted by the
    collection's own order by default; any search_books sort field also works. Get
    collection ids from list_collections."""
    cards, total = await _books_window(
        offset=offset,
        limit=max(1, min(limit, QUERY_PAGE_SIZE_MAX)),
        sort=_sort_spec(sort, order),
        collection_id=collection_id,
    )
    return SearchResult(
        total=total, limit=limit, offset=offset, books=[_summarize_card(c) for c in cards]
    )


_RELATED_PATHS = {
    "similar": "recommendations",
    "series": "series-books",
    "author": "author-books",
}


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Get related books"})
async def get_recommendations(
    book_id: int,
    kind: Literal["similar", "series", "author"] = "similar",
    limit: int = 10,
) -> list[dict]:
    """Books related to the given one: `similar` (BookOrbit's recommendations, up to
    25), other books in the same `series`, or more by the same `author`. Returns
    trimmed entries (id, title, authors, read status)."""
    rows = await client.get(f"/api/v1/books/{book_id}/{_RELATED_PATHS[kind]}") or []
    out = []
    for b in rows[: max(1, limit)]:
        if not isinstance(b, dict):
            continue
        entry = {
            "id": b.get("id"),
            "title": b.get("title"),
            "authors": b.get("authors") or [],
            "readStatus": _card_status(b),
        }
        if b.get("seriesIndex") is not None:
            entry["seriesIndex"] = b.get("seriesIndex")
        out.append(entry)
    return out


# ---- Write tools -----------------------------------------------------------


@mcp.tool(annotations={"title": "Update book metadata"})
async def update_book_metadata(
    book_id: int,
    metadata: dict | None = None,
    clear_fields: list[str] | None = None,
) -> dict:
    """Update a book's metadata. Only the fields you pass are written; every other
    field is left as it is.

    `metadata` takes BookOrbit metadata fields, e.g. {"title": ..., "subtitle": ...,
    "description": ..., "publisher": ..., "publishedDate": "YYYY-MM-DD",
    "publishedYear": int, "language": ..., "pageCount": int, "seriesName": ...,
    "seriesIndex": "1", "isbn10": ..., "isbn13": ..., "authors": [names],
    "genres": [...], "tags": [...]}, and provider ids (googleBooksId, goodreadsId,
    amazonId, hardcoverId, openLibraryId, ...). List fields (authors, genres, tags)
    replace the whole list: use add_tags / add_genres to merge instead.

    `clear_fields` empties fields, e.g. ["subtitle", "tags"]. A locked field can't be
    written: unlock it with set_field_locks first. `goodreadsId` is reduced to its
    bare numeric id. Returns the updated book.
    """
    body = _metadata_body(metadata, clear_fields)
    if not body:
        raise BookOrbitError("Pass at least one field in `metadata` or `clear_fields`.")
    return await client.patch(f"/api/v1/books/{book_id}/metadata", json=body)


_SELECTION_DOC = """
    Instead of `book_ids`, `selection` targets every book matching search_books
    `query` and `filters` and/or `library_id` (or {"all": true}). With a selection,
    `dry_run` (the default) writes nothing and returns how many books match and a
    sample; apply with dry_run=False and `expected_count` set to that count (refused
    if the count changed since). `dry_run` is ignored with book_ids."""


def _with_selection_doc(fn: Callable[..., Any]) -> Callable[..., Any]:
    fn.__doc__ = (fn.__doc__ or "").rstrip() + "\n" + _SELECTION_DOC
    return fn


@mcp.tool(annotations={"idempotentHint": True, "title": "Set read status"})
@_with_selection_doc
async def set_read_status(
    status: ReadStatus,
    book_ids: list[int] | None = None,
    started_at: str | None = None,
    finished_at: str | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> dict:
    """Set your reading status for one or more books: unread, want_to_read, reading,
    on_hold, rereading, read, skimmed or abandoned. Optionally record when you
    started or finished (YYYY-MM-DD or an ISO timestamp). Returns {book_ids, status}
    (or {matched, status} for a selection)."""
    fields: dict[str, Any] = {"status": status}
    for key, value in (("startedAt", started_at), ("finishedAt", finished_at)):
        if value is not None:
            if not _DATE_INPUT_RE.match(value):
                raise BookOrbitError(f"{key} must be YYYY-MM-DD or an ISO timestamp.")
            fields[key] = value
    target = await _bulk_target(
        book_ids,
        selection,
        dry_run=dry_run,
        expected_count=expected_count,
        action=f"set read status {status}",
    )
    if target.dry_run is not None:
        return target.dry_run
    await client.post("/api/v1/books/bulk-set-status", json={**target.body(), **fields})
    if target.selection:
        return {"matched": target.matched, "status": status}
    return {"book_ids": target.book_ids, "status": status}


@mcp.tool(annotations={"idempotentHint": True, "title": "Set personal rating"})
@_with_selection_doc
async def set_personal_rating(
    rating: int | None,
    book_ids: list[int] | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> dict:
    """Set your personal rating (1-5 stars) for one or more books, or pass null to
    clear it. Needs the library_edit_metadata permission. Returns {book_ids, rating}
    (or {matched, rating} for a selection)."""
    if rating is not None and not 1 <= rating <= 5:
        raise BookOrbitError("rating must be 1 to 5, or null to clear it.")
    target = await _bulk_target(
        book_ids,
        selection,
        dry_run=dry_run,
        expected_count=expected_count,
        action=f"set personal rating {rating}",
    )
    if target.dry_run is not None:
        return target.dry_run
    await client.post("/api/v1/books/bulk-set-rating", json={**target.body(), "rating": rating})
    if target.selection:
        return {"matched": target.matched, "rating": rating}
    return {"book_ids": target.book_ids, "rating": rating}


@mcp.tool(annotations={"idempotentHint": True, "destructiveHint": False, "title": "Add tags"})
@_with_selection_doc
async def add_tags(
    tags: list[str],
    book_ids: list[int] | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> dict:
    """Add tags to books, keeping their existing tags (idempotent). Books whose tags
    are locked are skipped and counted in `skipped_locked`. Returns {book_ids,
    updated_books, skipped_locked}."""
    return await _bulk_edit(
        book_ids,
        "tags",
        "add",
        tags,
        selection=selection,
        dry_run=dry_run,
        expected_count=expected_count,
    )


@mcp.tool(annotations={"idempotentHint": True, "title": "Remove tags"})
@_with_selection_doc
async def remove_tags(
    tags: list[str],
    book_ids: list[int] | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> dict:
    """Remove tags from books (idempotent; tags a book doesn't have are ignored).
    Books whose tags are locked are skipped. Returns {book_ids, updated_books,
    skipped_locked}."""
    return await _bulk_edit(
        book_ids,
        "tags",
        "remove",
        tags,
        selection=selection,
        dry_run=dry_run,
        expected_count=expected_count,
    )


@mcp.tool(annotations={"idempotentHint": True, "destructiveHint": False, "title": "Add genres"})
@_with_selection_doc
async def add_genres(
    genres: list[str],
    book_ids: list[int] | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> dict:
    """Add genres to books, keeping their existing genres (idempotent). Books whose
    genres are locked are skipped. Returns {book_ids, updated_books, skipped_locked}."""
    return await _bulk_edit(
        book_ids,
        "genres",
        "add",
        genres,
        selection=selection,
        dry_run=dry_run,
        expected_count=expected_count,
    )


@mcp.tool(annotations={"idempotentHint": True, "title": "Remove genres"})
@_with_selection_doc
async def remove_genres(
    genres: list[str],
    book_ids: list[int] | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> dict:
    """Remove genres from books (idempotent). Books whose genres are locked are
    skipped. Returns {book_ids, updated_books, skipped_locked}."""
    return await _bulk_edit(
        book_ids,
        "genres",
        "remove",
        genres,
        selection=selection,
        dry_run=dry_run,
        expected_count=expected_count,
    )


@mcp.tool(annotations={"idempotentHint": True, "title": "Set metadata field locks"})
async def set_field_locks(
    book_ids: list[int] | None = None,
    lock: list[str] | None = None,
    unlock: list[str] | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
) -> list[dict] | dict:
    """Lock or unlock metadata fields so curated values survive metadata refreshes.

    Field names: title, subtitle, authors, description, publisher, publishedYear,
    language, pageCount, seriesName, seriesIndex, isbn13, isbn10, genres, tags,
    rating, communityRating, cover, provider ids (goodreadsId, amazonId, ...),
    audiobook and comic fields. Pass ["all"] as `lock` or `unlock` to lock or unlock
    every field. Other locks on the book are kept. Returns [{book_id, locked_fields}].

    Instead of `book_ids`, `selection` (search_books `query` and `filters` and/or
    `library_id`, or {"all": true}) locks or unlocks every field of every matching
    book; it only takes ["all"]. With a selection, `dry_run` (the default) writes
    nothing and returns how many books match and a sample; apply with dry_run=False
    and `expected_count` set to that count. Returns {matched, locked}.
    """
    lock, unlock = list(lock or []), list(unlock or [])
    if not lock and not unlock:
        raise BookOrbitError("Provide at least one field in `lock` or `unlock`.")
    every = "all" in lock or "all" in unlock
    if every and (lock and unlock or lock not in ([], ["all"]) or unlock not in ([], ["all"])):
        raise BookOrbitError('"all" must be the only entry, in `lock` or in `unlock`.')
    if selection and not every:
        raise BookOrbitError(
            'With a selection, lock or unlock ["all"]; per-field locks need book_ids.'
        )
    if every:
        locked = bool(lock)
        target = await _bulk_target(
            book_ids,
            selection,
            dry_run=dry_run,
            expected_count=expected_count,
            action="lock every field" if locked else "unlock every field",
        )
        if target.dry_run is not None:
            return target.dry_run
        await client.post(
            "/api/v1/books/bulk-set-metadata-lock", json={**target.body(), "locked": locked}
        )
        if target.selection:
            return {"matched": target.matched, "locked": locked}
        fields = list(METADATA_LOCK_FIELDS) if locked else []
        return [{"book_id": b, "locked_fields": fields} for b in target.book_ids or []]
    if not book_ids:
        raise BookOrbitError("Pass at least one book id.")
    bad = sorted(set(lock + unlock) - set(METADATA_LOCK_FIELDS))
    if bad:
        raise _unknown_fields_error("lock field(s)", bad, METADATA_LOCK_FIELDS)
    both = sorted(set(lock) & set(unlock))
    if both:
        raise BookOrbitError(f"Field(s) both locked and unlocked: {', '.join(both)}.")

    results = []
    for book_id in book_ids:
        book = await client.get(f"/api/v1/books/{book_id}")
        wanted = (set(book.get("lockedFields") or []) | set(lock)) - set(unlock)
        fields = [f for f in METADATA_LOCK_FIELDS if f in wanted]
        await client.patch(f"/api/v1/books/{book_id}/metadata-locks", json={"lockedFields": fields})
        results.append({"book_id": book_id, "locked_fields": fields})
    return results


@mcp.tool(annotations={"title": "Create collection"})
async def create_collection(
    name: str,
    description: str | None = None,
    icon: str = "Library",
    is_public: bool = False,
) -> dict:
    """Create a collection. `icon` is a Lucide icon name (e.g. "Library",
    "BookMarked", "Star"). A public collection is visible to other users. Returns the
    created collection, including its id."""
    body: dict[str, Any] = {"name": name, "icon": icon, "isPublic": is_public}
    if description:
        body["description"] = description
    return await client.post("/api/v1/collections", json=body)


@mcp.tool(
    annotations={"destructiveHint": True, "idempotentHint": True, "title": "Delete collection"}
)
async def delete_collection(collection_id: int) -> str:
    """Delete a collection by id. The books in it are NOT deleted. This cannot be
    undone: confirm the id with list_collections first."""
    await client.delete(f"/api/v1/collections/{collection_id}")
    return f"Deleted collection {collection_id}."


@mcp.tool(
    annotations={"idempotentHint": True, "destructiveHint": False, "title": "Add to collections"}
)
async def add_to_collections(book_ids: list[int], collection_ids: list[int]) -> dict:
    """Add books to one or more collections, keeping their other collections
    (idempotent). Returns {book_ids, collection_ids}."""
    if not book_ids or not collection_ids:
        raise BookOrbitError("Pass at least one book id and one collection id.")
    for cid in collection_ids:
        await client.post(f"/api/v1/collections/{cid}/books", json={"bookIds": book_ids})
    return {"book_ids": book_ids, "collection_ids": collection_ids}


@mcp.tool(annotations={"idempotentHint": True, "title": "Remove from collections"})
async def remove_from_collections(book_ids: list[int], collection_ids: list[int]) -> dict:
    """Remove books from one or more collections, keeping their other collections
    (idempotent). The books themselves are not deleted. Returns {book_ids,
    collection_ids}."""
    if not book_ids or not collection_ids:
        raise BookOrbitError("Pass at least one book id and one collection id.")
    for cid in collection_ids:
        await client.delete(f"/api/v1/collections/{cid}/books", json={"bookIds": book_ids})
    return {"book_ids": book_ids, "collection_ids": collection_ids}


@mcp.tool(annotations={"idempotentHint": True, "title": "Set reading progress"})
async def set_reading_progress(
    book_file_id: int,
    percentage: float,
    cfi: str | None = None,
    page_number: int | None = None,
    position_seconds: float | None = None,
) -> str:
    """Record your reading position in one book file.

    `book_file_id` comes from get_book's `files` (use the file with role "primary"
    unless you read another format). `percentage` is 0-100. Optionally pass a resume
    point: an EPUB `cfi`, a `page_number` (PDF/comics), or `position_seconds`
    (audiobooks). To mark a book finished, use set_read_status with "read".
    """
    if not 0 <= percentage <= 100:
        raise BookOrbitError("percentage must be between 0 and 100.")
    body: dict[str, Any] = {"percentage": percentage}
    for key, value in (
        ("cfi", cfi),
        ("pageNumber", page_number),
        ("positionSeconds", position_seconds),
    ):
        if value is not None:
            body[key] = value
    await client.post(f"/api/v1/books/files/{book_file_id}/progress", json=body)
    return f"Set reading progress for file {book_file_id} to {percentage}%."


@mcp.tool(
    annotations={"destructiveHint": True, "idempotentHint": True, "title": "Reset reading progress"}
)
async def reset_progress(
    book_ids: list[int],
    scope: Literal["progress", "everything"] = "progress",
) -> dict:
    """Clear your reading progress for one or more books. This cannot be undone.

    `scope` "progress" clears the saved position in each of the book's files.
    "everything" resets the book's whole reading state: positions (reader, audio,
    KOReader), reading sessions and Kobo sync state. Neither changes the read status
    (use set_read_status). Returns {scope, reset:[ids], failed:[{book_id, error}]}.
    """
    reset: list[int] = []
    failed: list[dict] = []
    for book_id in book_ids:
        try:
            if scope == "everything":
                await client.post(f"/api/v1/books/{book_id}/reset-reading-state")
            else:
                entries = await client.get(f"/api/v1/books/{book_id}/progress") or []
                for entry in entries:
                    if isinstance(entry, dict) and entry.get("fileId") is not None:
                        await client.delete(f"/api/v1/books/files/{entry['fileId']}/progress")
            reset.append(book_id)
        except BookOrbitError as exc:
            failed.append({"book_id": book_id, "error": str(exc)})
    return {"scope": scope, "reset": reset, "failed": failed}


# ---- Search & discovery ----------------------------------------------------


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Search books"})
async def search_books(
    query: str = "",
    filters: dict | None = None,
    sort: str = "title",
    order: Literal["asc", "desc"] = "asc",
    limit: int = 50,
    offset: int = 0,
) -> SearchResult:
    """Search and filter the library on the server, returning one page of summaries.

    `query` is BookOrbit's free-text search (title, authors, series, ISBN, ...).
    `filters` is an optional object; every key narrows the result (AND):
      - tags: [str], tags_mode: "any" (default) | "all" — exact tag names
      - genres: [str], genres_mode: "any" | "all" — exact genre names
      - authors: [str] — any author whose name contains one of these
      - series: [str] — exact series names (see list_series)
      - collection_ids: [int], library_ids: [int] — from list_collections /
        list_libraries
      - read_status: str or [str] — unread, want_to_read, reading, on_hold, rereading,
        read, skimmed, abandoned ("unread" also matches books never marked)
      - missing: fields that must be empty — tags, genres, authors, collections,
        series, description, isbn, publisher, language, pageCount, publishedDate,
        cover, rating (yours), communityRating (from any provider), amazonRating,
        goodreadsRating, googleRating, hardcoverRating
      - missing_mode: "all" (default) keeps books where every listed field is empty;
        "any" keeps books missing at least one (good for enrichment sweeps)
      - rules: a raw BookOrbit filter group, for anything the keys above don't cover
    Lists take at most 20 values. `sort` is one of: title, author, series, seriesIndex,
    addedAt, updatedAt, publishedDate, publishedYear, pageCount, rating, publisher,
    fileSize, readProgress, readStatus, format, lastReadAt, startedAt, finishedAt,
    language, metadataScore, relevance (with `query`), random. `limit` is capped at 200.
    Returns {total, limit, offset, books}.
    """
    flt = await _search_filter(filters or {})
    limit = max(1, min(limit, QUERY_PAGE_SIZE_MAX))
    cards, total = await _books_window(
        offset=offset, limit=limit, filter=flt, sort=_sort_spec(sort, order), q=query or None
    )
    return SearchResult(
        total=total, limit=limit, offset=offset, books=[_summarize_card(c) for c in cards]
    )


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "List authors"})
async def list_authors(query: str = "", limit: int = 100, offset: int = 0) -> dict:
    """List authors with per-author book counts, sorted by name. `query` filters by
    name (BookOrbit's author search). Returns {total, authors:[{id, name, book_count}]}."""

    async def fetch(page: int, size: int) -> dict[str, Any]:
        params: dict[str, Any] = {"page": page, "size": size}
        if query:
            params["q"] = query
        return await client.get("/api/v1/authors", params=params)

    rows, total = await _fetch_window(
        fetch, offset=offset, limit=max(1, min(limit, 500)), max_page_size=100
    )
    return {
        "total": total,
        "authors": [
            {"id": a.get("id"), "name": a.get("name"), "book_count": a.get("bookCount")}
            for a in rows
        ],
    }


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Books by author"})
async def books_by_author(author: str, limit: int = 50, offset: int = 0) -> SearchResult:
    """List books by an author. Matches any author whose name contains `author`
    (case- and accent-insensitive), so "tolkien" finds "J.R.R. Tolkien". Sorted by
    publication year, then title."""
    limit = max(1, min(limit, QUERY_PAGE_SIZE_MAX))
    cards, total = await _books_window(
        offset=offset,
        limit=limit,
        filter=all_of(rule("author", "includesAny", [author])),
        sort=[sort_by("publishedYear"), sort_by("title")],
    )
    return SearchResult(
        total=total, limit=limit, offset=offset, books=[_summarize_card(c) for c in cards]
    )


async def _count_books(flt: dict[str, Any] | None = None) -> int:
    page = await client.query_books(build_book_query(filter=flt, size=1))
    return int(page.get("total") or 0)


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Reading stats"})
async def get_reading_stats() -> dict:
    """Your reading stats: book counts by read status (they add up to the total;
    books never marked count as unread), your ratings (count, average and 1-5
    distribution), and BookOrbit's reading summary (tracked, in progress, completed,
    mean progress). Counts come from small server-side queries, not a library scan."""
    status_flts = [all_of(rule("readStatus", "includesAny", [s])) for s in READ_STATUSES]
    rating_flts = [all_of(rule("rating", "eq", n)) for n in range(1, 6)]
    total, *counts = await asyncio.gather(
        _count_books(), *(_count_books(f) for f in status_flts + rating_flts)
    )
    by_status = dict(zip(READ_STATUSES, counts[: len(READ_STATUSES)], strict=True))
    ratings = dict(zip(range(1, 6), counts[len(READ_STATUSES) :], strict=True))
    rated = sum(ratings.values())
    avg = round(sum(n * c for n, c in ratings.items()) / rated, 2) if rated else None
    result: dict[str, Any] = {
        "total": total,
        "by_status": by_status,
        "rated_count": rated,
        "avg_rating": avg,
        "ratings": ratings,
    }
    with suppress(BookOrbitError):
        result["reading"] = await client.get("/api/v1/user-statistics/summary")
    return result


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Export library"})
async def export_library(
    format: Literal["json", "csv"] = "json",
    query: str = "",
    filters: dict | None = None,
    collection_id: int | None = None,
    library_id: int | None = None,
    fields: list[str] | None = None,
    full: bool = False,
    offset: int = 0,
    limit: int = 500,
    ctx: Context | None = None,
) -> dict:
    """Export books as JSON or CSV: the whole library, one collection or library, or
    any search_books `query`/`filters` selection, sorted by title.

    Default columns: id, title, authors, series, readStatus, rating, genres, tags.
    Pass `fields` to choose columns, or `full=True` for all of them: id, title,
    subtitle, authors, series, seriesIndex, publisher, publishedDate, publishedYear,
    language, pageCount, isbn13, hardcoverId, genres, tags, narrators, rating,
    readStatus, readingProgress, formats, addedAt, metadataScore, lockedFields,
    libraryId. (Descriptions and per-provider ids are only on get_book.)

    Large exports can exceed the response size limit, so prefer `csv`, keep `fields`
    narrow, and page with `offset`/`limit` (max 5000 per call); `total` says how many
    books match. Returns {format, total, offset, limit, returned, fields, content}.
    """
    if fields:
        bad = sorted(set(fields) - set(_EXPORT_FIELDS))
        if bad:
            raise BookOrbitError(
                f"Unknown export field(s): {', '.join(bad)}. "
                f"Available: {', '.join(_EXPORT_FIELDS)}."
            )
        cols = list(fields)
    elif full:
        cols = list(_EXPORT_FIELDS)
    else:
        cols = list(_EXPORT_DEFAULT_FIELDS)
    limit = max(1, min(limit, EXPORT_LIMIT_MAX))

    cards, total = await _books_window(
        offset=offset,
        limit=limit,
        filter=await _search_filter(filters or {}),
        q=query or None,
        sort=[sort_by("title")],
        library_id=library_id,
        collection_id=collection_id,
        ctx=ctx,
    )
    rows = [{c: _EXPORT_FIELDS[c](card) for c in cols} for card in cards]

    if format == "json":
        content = json.dumps(rows, ensure_ascii=False, separators=(",", ":"))
    else:
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow(cols)
        for row in rows:
            writer.writerow(
                ["; ".join(str(x) for x in v) if isinstance(v, list) else v for v in row.values()]
            )
        content = buf.getvalue()
    return {
        "format": format,
        "total": total,
        "offset": offset,
        "limit": limit,
        "returned": len(rows),
        "fields": cols,
        "content": content,
    }


@mcp.tool(annotations={"readOnlyHint": True, "openWorldHint": True, "title": "Ping / whoami"})
async def ping() -> dict:
    """Liveness + auth probe. `ok` false means the server is unreachable; ok=true with
    authenticated=false means it is up but the API key is missing or was rejected, so
    the client can tell "down" from "bad key" before a long batch.

    Once authenticated, also reports the server version, the key's owner and its
    effective permissions (a key can hold fewer than its owner), and library and
    book counts.
    """
    result: dict[str, Any] = {"ok": False, "authenticated": False}

    # Public liveness probe: no credential needed.
    try:
        health = (await client._http.get("/api/v1/health")).json()
    except Exception as exc:  # transport-level failure or non-JSON reply
        result["error"] = str(exc)
        return result
    result["ok"] = isinstance(health, dict) and health.get("status") == "ok"
    if not result["ok"]:
        result["error"] = f"health check reported: {health}"
        return result

    try:
        me = await client.get("/api/v1/auth/me")
    except BookOrbitError as exc:
        result["error"] = str(exc)
        return result
    result.update(
        authenticated=True,
        user=me.get("username"),
        authentication_method=me.get("authenticationMethod"),
        permissions=me.get("permissions") or [],
    )
    with suppress(BookOrbitError):
        info = await client.get("/api/v1/app-info")
        result["server_version"] = info.get("version")
        if info.get("updateAvailable"):
            result["latest_version"] = info.get("latestVersion")
    with suppress(BookOrbitError):
        result["library_count"] = len(await client.get("/api/v1/libraries") or [])
    with suppress(BookOrbitError):
        result["book_count"] = (await client.get("/api/v1/statistics/summary"))["totalBooks"]
    return result


# ---- Bulk & additive writes ------------------------------------------------


def _selection_payloads(patch: dict) -> list[dict[str, Any]]:
    """The bulk-edit payloads of a patch meant for a selection, which can only
    carry bulk-edit fields."""
    payloads, body = _bulk_edit_plan(patch)
    if body:
        raise BookOrbitError(
            f"With a selection, only bulk-edit fields can be written "
            f"({', '.join(_BULK_EDITABLE)}); {', '.join(sorted(body))} must be written "
            "per book: pass book_ids instead."
        )
    return payloads


async def _apply_selection_patch(
    target: Target, payloads: list[dict[str, Any]], ctx: Context | None
) -> dict[str, Any]:
    """Apply bulk-edit payloads to a confirmed selection. A patch that needs two
    bulk calls (adds and removes) is applied to the ids the selection resolves to
    now, so the second call can't reach different books than the first."""
    assert target.selection is not None
    chunks: list[list[dict[str, Any]]]
    if len(payloads) == 1:
        chunks = [[{"query": target.selection.server_query(), "fields": payloads[0]}]]
    else:
        ids = await target.selection.resolve_ids(target.matched, ctx)
        if len(ids) != target.matched:
            raise BookOrbitError(
                f"The selection changed while it was being listed ({len(ids)} books, not "
                f"{target.matched}); nothing was written. Run the dry run again."
            )
        chunks = [
            [
                {"bookIds": ids[i : i + BULK_CHUNK_SIZE], "fields": fields}
                for i in range(0, len(ids), BULK_CHUNK_SIZE)
            ]
            for fields in payloads
        ]
    calls: list[dict[str, Any]] = []
    skipped: Counter[str] = Counter()
    for call_bodies in chunks:
        updated = 0
        for req in call_bodies:
            result = await client.post("/api/v1/books/bulk-edit-metadata", json=req) or {}
            updated += int(result.get("updatedBooks") or 0)
            for field, r in (result.get("fields") or {}).items():
                skipped[field] += int((r or {}).get("skippedLocked") or 0)
        calls.append({"fields": sorted(call_bodies[0]["fields"]), "updated_books": updated})
    return {"matched": target.matched, "calls": calls, "skipped_locked": dict(skipped)}


_BULK_EDITABLE = (
    "tags",
    "genres",
    "narrators",
    "authors",
    "seriesName",
    "seriesMemberships",
    "publisher",
    "language",
    "publishedYear",
)


@mcp.tool(annotations={"title": "Bulk update metadata"})
async def bulk_update_metadata(
    book_ids: list[int] | None = None,
    patch: dict | None = None,
    items: list[dict] | None = None,
    selection: dict | None = None,
    dry_run: bool = True,
    expected_count: int | None = None,
    ctx: Context | None = None,
) -> dict:
    """Apply metadata patches to many books in one call.

    Pass `book_ids` + a single `patch` (applied to all), `items`
    (`[{"book_id": int, "patch": {...}}]`) for per-book patches, or `selection` +
    `patch` for every book matching a search.
    A `patch` may combine:
      - "tags"/"genres"/"narrators": {"add": [...], "remove": [...]} — merges.
      - "metadata": {field: value, ...} — any update_book_metadata field (isbn13,
        language, publisher, seriesName, ...), plus "narrators": [names] (replaces
        the list); only those fields are written. "seriesMemberships":
        [{"seriesName", "seriesIndex", "expectedBookCount"}] replaces every series a
        book is in (expectedBookCount is shared by all books of that series).
      - "clear_fields": [field, ...] — fields to empty.

    `selection` takes search_books `query` and `filters`, and/or `library_id`, or
    {"all": true}. With a selection, `dry_run` (the default) writes nothing and
    returns how many books match and a sample; apply with dry_run=False and
    `expected_count` set to that count (refused if the count changed). Only
    bulk-edit fields can be written to a selection: tags, genres, narrators,
    authors, seriesName, seriesMemberships, publisher, language, publishedYear.
    `dry_run` is ignored with book_ids or items.

    Books that share a patch are written together: the bulk-edit fields above go
    through BookOrbit's bulk edit (a few calls however many books), other fields
    one book at a time. Bulk edit skips books where a field is locked;
    `skipped_locked` counts those per field. Partial success is reported per book;
    one bad id never fails the batch. For read status use bulk_set_read_status.
    Returns {updated:[ids], failed:[{book_id, error}], skipped_locked:{field:
    count}}, or for a selection {matched, calls:[{fields, updated_books}],
    skipped_locked}.
    """
    if selection:
        if items or book_ids:
            raise BookOrbitError("Pass selection+patch, book_ids+patch OR items, not several.")
        if not patch:
            raise BookOrbitError("A selection needs a patch.")
        payloads = _selection_payloads(patch)  # validate before counting
        target = await _bulk_target(
            None,
            selection,
            dry_run=dry_run,
            expected_count=expected_count,
            action="bulk_update_metadata",
        )
        if target.dry_run is not None:
            return target.dry_run
        return await _apply_selection_patch(target, payloads, ctx)
    if items and (book_ids or patch):
        raise BookOrbitError("Pass either book_ids+patch OR items, not both.")
    if not items and not (book_ids and patch):
        raise BookOrbitError("Provide book_ids+patch, selection+patch, or items.")

    work: list[dict[str, Any]] = (
        items if items else [{"book_id": bid, "patch": patch} for bid in (book_ids or [])]
    )
    order = {id(entry): i for i, entry in enumerate(work)}
    failed: list[tuple[int, dict]] = []
    groups: dict[str, tuple[dict, list[tuple[int, int]]]] = {}
    for entry in work:
        bid, entry_patch = entry.get("book_id"), entry.get("patch") or {}
        try:
            if not isinstance(bid, int) or isinstance(bid, bool):
                raise BookOrbitError("each item needs an integer 'book_id'")
            _bulk_edit_plan(entry_patch)  # validate before anything is written
        except BookOrbitError as exc:
            failed.append((order[id(entry)], {"book_id": bid, "error": str(exc)}))
            continue
        key = json.dumps(entry_patch, sort_keys=True, default=str)
        groups.setdefault(key, (entry_patch, []))[1].append((order[id(entry)], bid))

    total = sum(len(members) for _, members in groups.values())
    done = 0
    updated: list[tuple[int, int]] = []
    skipped: Counter[str] = Counter()
    for group_patch, members in groups.values():
        position = {bid: pos for pos, bid in members}
        ok, bad, group_skipped = await _apply_bulk_patch([b for _, b in members], group_patch)
        updated += [(position[b], b) for b in ok]
        failed += [(position[f["book_id"]], f) for f in bad]
        skipped.update(group_skipped)
        done += len(members)
        if ctx is not None:
            await ctx.report_progress(progress=done, total=total)
    return {
        "updated": [b for _, b in sorted(updated)],
        "failed": [f for _, f in sorted(failed, key=lambda x: x[0])],
        "skipped_locked": dict(skipped),
    }


# ---- Metadata lookups ------------------------------------------------------

_METADATA_STREAM_PATH = "/api/v1/metadata-fetch/stream"
# External providers can be slow; the stream ends when every provider has answered.
METADATA_STREAM_TIMEOUT = 180.0
# Named SSE event BookOrbit uses for a provider that timed out, was throttled or failed.
_PROVIDER_STATUS_EVENT = "provider-status"


async def _stream_metadata_search(params: dict[str, Any]) -> tuple[list[dict], dict[str, str]]:
    """Read BookOrbit's metadata search stream (server-sent events) to the end.

    Unnamed events are candidates, one per provider match. `provider-status` events
    name a provider whose search timed out, was throttled or failed. Returns
    (candidates, {provider: outcome}).
    """
    candidates: list[dict] = []
    failures: dict[str, str] = {}
    event: str | None = None
    data: list[str] = []

    def dispatch() -> None:
        if not data:
            return
        with suppress(json.JSONDecodeError):
            payload = json.loads("\n".join(data))
            if not isinstance(payload, dict):
                return
            if event == _PROVIDER_STATUS_EVENT:
                if payload.get("provider"):
                    failures[str(payload["provider"])] = str(payload.get("outcome") or "failed")
            else:
                candidates.append(payload)

    headers = {**client.auth_headers(), "Accept": "text/event-stream"}
    try:
        async with client._http.stream(
            "GET",
            _METADATA_STREAM_PATH,
            params=params,
            headers=headers,
            timeout=METADATA_STREAM_TIMEOUT,
        ) as resp:
            if resp.status_code >= 400:
                await resp.aread()
                raise _api_error("GET", _METADATA_STREAM_PATH, resp)
            async for line in resp.aiter_lines():
                if not line:
                    dispatch()
                    event, data = None, []
                    continue
                if line.startswith(":"):
                    continue
                name, _, value = line.partition(":")
                value = value[1:] if value.startswith(" ") else value
                if name == "event":
                    event = value
                elif name == "data":
                    data.append(value)
            dispatch()
    except httpx.TimeoutException as exc:
        raise BookOrbitError(
            "The metadata search timed out: external providers can be slow. "
            "Try fewer providers or retry."
        ) from exc
    except httpx.TransportError as exc:
        raise BookOrbitError(f"Could not reach BookOrbit at {client._base_url}: {exc}") from exc
    return candidates, failures


async def _search_metadata(params: dict[str, Any], providers: list[str] | None) -> dict:
    """Search the enabled metadata providers and report each one's outcome."""
    rows = await client.get("/api/v1/metadata-fetch/providers") or []
    enabled = [str(r["key"]) for r in rows if isinstance(r, dict) and r.get("key")]
    requested = list(dict.fromkeys(providers)) if providers else enabled
    active = [p for p in requested if p in enabled]

    candidates: list[dict] = []
    failures: dict[str, str] = {}
    if active:
        candidates, failures = await _stream_metadata_search(
            {**params, "providers": ",".join(active)}
        )

    counts = Counter(str(c.get("provider")) for c in candidates)
    statuses: list[dict[str, Any]] = []
    for p in requested:
        if p not in enabled:
            statuses.append(
                {
                    "provider": p,
                    "status": "disabled",
                    "count": 0,
                    "reason": "not enabled on this server. "
                    f"Enabled: {', '.join(enabled) or 'none'}.",
                }
            )
        elif p in failures:
            statuses.append({"provider": p, "status": failures[p], "count": counts[p]})
        elif counts[p]:
            statuses.append({"provider": p, "status": "ok", "count": counts[p]})
        else:
            statuses.append(
                {"provider": p, "status": "empty", "count": 0, "reason": "ran and found no match"}
            )
    return {
        "providers": requested,
        "provider_status": statuses,
        "count": len(candidates),
        "candidates": candidates,
    }


@mcp.tool(
    annotations={
        "readOnlyHint": True,
        "idempotentHint": True,
        "openWorldHint": True,
        "title": "Look up metadata by ISBN",
    }
)
async def isbn_lookup(isbn: str, providers: list[str] | None = None) -> dict:
    """Look up an ISBN with BookOrbit's metadata providers (Google Books, Goodreads,
    Amazon, OpenLibrary, ... whichever are enabled on the server). Read-only: changes
    no book. `providers` limits the search to some provider keys (lowercase, e.g.
    ["google", "openLibrary"]); by default every enabled provider is asked.
    Returns {isbn, providers, provider_status, count, candidates} — see
    fetch_metadata_candidates for what provider_status means."""
    return {"isbn": isbn, **await _search_metadata({"isbn": isbn}, providers)}


@mcp.tool(
    annotations={"readOnlyHint": True, "openWorldHint": True, "title": "Fetch metadata candidates"}
)
async def fetch_metadata_candidates(
    book_id: int,
    providers: list[str] | None = None,
    isbn: str | None = None,
    title: str | None = None,
    author: str | None = None,
) -> dict:
    """Fetch candidate metadata for a book from external providers. Read-only: it
    does NOT change the book.

    With just `book_id`, BookOrbit searches using the book's own stored metadata and
    provider ids. Pass `isbn`, `title` or `author` to search with other terms.
    `providers` limits the search to some provider keys (lowercase, e.g. ["google",
    "goodreads", "amazon"]); by default every enabled provider is asked. Each
    candidate carries its `provider`, `providerId` and that provider's fields.

    `provider_status` reports each requested provider as: ok (n candidates), empty
    (ran but found no match), timeout / throttled / failed (the provider's search
    broke, so its silence is not a real no-match), or disabled (not enabled on this
    server, or not a provider key). Returns {book_id, providers, provider_status,
    count, candidates}.
    """
    params: dict[str, Any] = {"bookId": book_id}
    for key, value in (("isbn", isbn), ("title", title), ("author", author)):
        if value:
            params[key] = value
    return {"book_id": book_id, **await _search_metadata(params, providers)}


@mcp.tool(annotations={"idempotentHint": True, "title": "Bulk set read status"})
async def bulk_set_read_status(items: list[dict], ctx: Context | None = None) -> dict:
    """Set per-book reading status in bulk — e.g. importing a Goodreads CSV where each
    book has its own status. `items` is [{"book_id": int, "status": str}], with
    status one of unread, want_to_read, reading, on_hold, rereading, read, skimmed,
    abandoned. Books are grouped by status and sent in ONE call per distinct
    status (not one per book). Returns {updated, by_status:{status:count}, failed}.
    """
    valid = set(get_args(ReadStatus))
    groups: dict[str, list[int]] = {}
    failed: list[dict] = []
    for entry in items:
        bid = entry.get("book_id")
        status = entry.get("status")
        if not isinstance(bid, int) or not isinstance(status, str) or status not in valid:
            failed.append({"book_id": bid, "error": f"invalid book_id/status: {entry}"})
            continue
        groups.setdefault(status, []).append(bid)

    updated: list[int] = []
    by_status: dict[str, int] = {}
    # One backend call per status group; report books processed as each lands.
    total = sum(len(ids) for ids in groups.values())
    for status, ids in groups.items():
        await client.post("/api/v1/books/bulk-set-status", json={"bookIds": ids, "status": status})
        updated.extend(ids)
        by_status[status] = len(ids)
        if ctx is not None:
            await ctx.report_progress(progress=len(updated), total=total)
    return {"updated": updated, "by_status": by_status, "failed": failed}


# Duplicate scans (BookOrbit v3.8.0 book-duplicates module).
_DUP_REASONS = {
    "duplicate": ("file_hash", "isbn", "exact_metadata", "fuzzy_metadata"),
    "other_format": ("same_work", "title_author", "series_position"),
}
_DUP_GROUPS_PAGE_SIZE = 50
# Seconds between scan status checks while waiting for a scan to finish.
DUP_POLL_INTERVAL = 2.0


def _dup_scan_summary(scan: dict) -> dict:
    return {
        "scan_id": scan.get("id"),
        "status": scan.get("status"),
        "library_ids": scan.get("libraryIds"),
        "similarity_percent": scan.get("similarityPercent"),
        "progress_percent": scan.get("progressPercent"),
        "total_groups": scan.get("totalGroups"),
        "total_other_format_pairs": scan.get("totalOtherFormatPairs"),
        "total_reclaimable_bytes": scan.get("totalReclaimableBytes"),
    }


def _dup_group(group: dict) -> dict:
    books = [b for b in group.get("books") or [] if isinstance(b, dict)]
    isbns = {b.get("isbn13") or b.get("isbn10") for b in books} - {None}
    return {
        "id": group.get("id"),
        "kind": group.get("kind"),
        "reasons": group.get("reasons") or [],
        "max_title_similarity": group.get("maxTitleSimilarity"),
        "reclaimable_bytes": group.get("reclaimableBytes"),
        "distinct_isbns": len(isbns) > 1,
        "books": [
            {
                "id": b.get("id"),
                "title": b.get("title"),
                "authors": b.get("authors") or [],
                "isbn13": b.get("isbn13"),
                "isbn10": b.get("isbn10"),
                "formats": sorted(
                    {f.get("format") for f in b.get("files") or [] if f.get("format")}
                ),
                "library": b.get("libraryName"),
                "metadata_score": b.get("metadataScore"),
            }
            for b in books
        ],
    }


@mcp.tool(annotations={"destructiveHint": False, "title": "Find duplicates"})
async def find_duplicates(
    library_id: int | None = None,
    similarity_percent: int = 90,
    kind: Literal["duplicate", "other_format"] = "duplicate",
    reason: str | None = None,
    max_groups: int = 50,
    scan_id: int | None = None,
    wait_seconds: float = 120,
    ctx: Context | None = None,
) -> dict:
    """Find duplicate books with BookOrbit's duplicate scanner. It never merges or
    deletes anything: it only reports groups.

    Runs (or reuses) a scan over one library or, by default, every library you can
    access, then lists its groups. `kind` "duplicate" finds copies of the same book
    (reasons: file_hash, isbn, exact_metadata, fuzzy_metadata); "other_format" finds
    the same work in another format (same_work, title_author, series_position).
    `reason` narrows to one reason. `similarity_percent` (70-100) sets how close
    fuzzy title matches must be. Each group lists its books and `distinct_isbns`
    (true means the books carry different ISBNs: likely separate editions).

    A scan runs in the background. If it is still running after `wait_seconds`, this
    returns status "running" and its scan_id: call again with that `scan_id` to
    collect the result. Needs an API key with read-and-write access and the
    library_delete_books permission (BookOrbit gates the scanner behind it).
    """
    if not 70 <= similarity_percent <= 100:
        raise BookOrbitError("similarity_percent must be between 70 and 100.")
    if reason is not None and reason not in _DUP_REASONS[kind]:
        raise BookOrbitError(
            f"reason {reason!r} does not apply to kind {kind!r}. "
            f"Valid: {', '.join(_DUP_REASONS[kind])}."
        )
    max_groups = max(1, max_groups)

    reused = False
    if scan_id is not None:
        scan = await client.get(f"/api/v1/book-duplicates/scans/{scan_id}")
    else:
        scan = await client.get("/api/v1/book-duplicates/scans/active")
        reused = bool(scan)
        if not scan:
            body: dict[str, Any] = {"similarityPercent": similarity_percent}
            if library_id is not None:
                body["libraryId"] = library_id
            scan = await client.post("/api/v1/book-duplicates/scans", json=body)

    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.0, wait_seconds)
    while scan.get("status") in ("queued", "running"):
        if ctx is not None and scan.get("progressPercent") is not None:
            await ctx.report_progress(progress=scan["progressPercent"], total=100)
        if loop.time() >= deadline:
            return {
                **_dup_scan_summary(scan),
                "reused_active_scan": reused,
                "message": f"Scan still running: call find_duplicates(scan_id={scan.get('id')}) "
                "again to collect the groups.",
            }
        await asyncio.sleep(DUP_POLL_INTERVAL)
        scan = await client.get(f"/api/v1/book-duplicates/scans/{scan['id']}")

    if scan.get("status") != "completed":
        raise BookOrbitError(
            f"Duplicate scan {scan.get('id')} {scan.get('status')}"
            + (f" ({scan['errorCode']})" if scan.get("errorCode") else "")
            + "."
        )

    groups: list[dict] = []
    total = 0
    page = 1  # this endpoint's pages start at 1
    while len(groups) < max_groups:
        params: dict[str, Any] = {"page": page, "pageSize": _DUP_GROUPS_PAGE_SIZE, "kind": kind}
        if reason:
            params["reason"] = reason
        result = await client.get(
            f"/api/v1/book-duplicates/scans/{scan['id']}/groups", params=params
        )
        batch = result.get("groups") or []
        total = int(result.get("total") or 0)
        groups.extend(_dup_group(g) for g in batch)
        if len(batch) < _DUP_GROUPS_PAGE_SIZE or len(groups) >= total:
            break
        page += 1
    groups = groups[:max_groups]
    return {
        **_dup_scan_summary(scan),
        "reused_active_scan": reused,
        "kind": kind,
        "group_count": total,
        "returned": len(groups),
        "groups": groups,
    }


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "List libraries"})
async def list_libraries() -> list[dict]:
    """List your BookOrbit libraries: id, name, book count, whether its folders are
    watched for new files, its folders on the server (id + path), and allowed
    formats. Use it to see where a manually added file lands and which library to
    rescan, or to get ids for search_books' library_ids filter."""
    libs = await client.get("/api/v1/libraries") or []
    return [
        {
            "id": lib.get("id"),
            "name": lib.get("name"),
            "book_count": lib.get("bookCount"),
            "watch": lib.get("watch"),
            "paths": [
                {"id": f.get("id"), "path": f.get("path")}
                for f in (lib.get("folders") or [])
                if isinstance(f, dict)
            ],
            "allowed_formats": lib.get("allowedFormats"),
        }
        for lib in libs
        if isinstance(lib, dict)
    ]


# Seconds between scan-history checks while waiting for a library scan.
SCAN_POLL_INTERVAL = 2.0


def _scan_job(job: dict) -> dict:
    return {
        "job_id": job.get("id"),
        "status": job.get("status"),
        "triggered_by": job.get("triggeredBy"),
        "started_at": job.get("startedAt"),
        "completed_at": job.get("completedAt"),
        "added": job.get("addedCount"),
        "updated": job.get("updatedCount"),
        "missing": job.get("missingCount"),
        "error": job.get("errorMessage"),
    }


@mcp.tool(annotations={"destructiveHint": False, "openWorldHint": True, "title": "Refresh library"})
async def refresh_library(library_id: int, wait_seconds: float = 0) -> dict:
    """Scan a library's folders so BookOrbit imports files added on disk and notices
    removed ones. Use after placing a book in one of the library's folders (see
    list_libraries for ids and folders).

    The scan runs in the background. With `wait_seconds` > 0 this waits up to that
    long for it to finish and reports how many books were added, updated or found
    missing; otherwise it returns at once with status "running". BookOrbit refuses a
    second scan while one is running. Needs the manage_libraries permission.
    Returns {library_id, job_id, status, added, updated, missing, error}.
    """
    started = await client.post(f"/api/v1/scanner/libraries/{library_id}/scan")
    job_id = (started or {}).get("jobId")
    result: dict[str, Any] = {"library_id": library_id, "job_id": job_id, "status": "running"}
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.0, wait_seconds)
    while job_id is not None and loop.time() < deadline:
        await asyncio.sleep(SCAN_POLL_INTERVAL)
        history = await client.get(
            f"/api/v1/scanner/libraries/{library_id}/scan-history", params={"limit": 5}
        )
        job = next((j for j in history or [] if j.get("id") == job_id), None)
        if job is not None:
            result = {"library_id": library_id, **_scan_job(job)}
            if job.get("status") != "running":
                break
    return result


@mcp.tool(
    annotations={"destructiveHint": False, "openWorldHint": True, "title": "Rescan book dock"}
)
async def book_dock_rescan() -> dict:
    """Rescan BookOrbit's book dock: the drop folder where new files wait for review
    before they are imported into a library. Use it to pick up files the folder
    watcher missed. Files found still need reviewing and finalizing in BookOrbit
    before they enter a library. Needs the manage_book_dock permission. Returns
    {status} and, when the key can read the book dock, its current `summary`.
    """
    await client.post("/api/v1/book-dock/rescan")
    result: dict[str, Any] = {"status": "book dock rescan triggered"}
    with suppress(BookOrbitError):
        result["summary"] = await client.get("/api/v1/book-dock/summary")
    return result


# ---- Series, smart scopes, statistics, reading history -----------------------


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "List series"})
async def list_series(
    query: str = "",
    status: Literal["not_started", "in_progress", "complete", "has_gaps"] | None = None,
    sort: Literal["name", "bookCount", "lastAddedAt", "readProgress", "relevance"] = "name",
    order: Literal["asc", "desc"] = "asc",
    limit: int = 50,
    offset: int = 0,
) -> dict:
    """List series with your progress in each: how many books you own, have read and
    are reading, missing volumes (`gaps`), and the next book to read. `status`
    narrows to series you haven't started, are in the middle of, have finished, or
    that have gaps. Returns {total, series:[...]}; use get_series_books for the
    books in one series."""

    async def fetch(page: int, size: int) -> dict[str, Any]:
        params: dict[str, Any] = {"page": page, "size": size, "sort": sort, "order": order}
        if query:
            params["q"] = query
        if status:
            params["completionStatus"] = status
        return await client.get("/api/v1/series", params=params)

    rows, total = await _fetch_window(
        fetch, offset=offset, limit=max(1, min(limit, 500)), max_page_size=100
    )
    series = []
    for s in rows:
        entry = {
            "id": s.get("id"),
            "name": s.get("name"),
            "authors": s.get("authors") or [],
            "book_count": s.get("bookCount"),
            "read_count": s.get("readCount"),
            "reading_count": s.get("readingCount"),
            "expected_book_count": s.get("expectedBookCount"),
            "gaps": s.get("gaps") or [],
        }
        if s.get("nextBookId") is not None:
            entry["next"] = {
                "book_id": s.get("nextBookId"),
                "title": s.get("nextTitle"),
                "index": s.get("nextIndex"),
            }
        series.append(entry)
    return {"total": total, "series": series}


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Get books in a series"}
)
async def get_series_books(
    series_id: int,
    sort: Literal["seriesIndex", "title", "addedAt"] = "seriesIndex",
    order: Literal["asc", "desc"] = "asc",
    limit: int = 50,
    offset: int = 0,
) -> SearchResult:
    """List the books in a series (in reading order by default) as trimmed
    summaries. Get series ids from list_series."""

    async def fetch(page: int, size: int) -> dict[str, Any]:
        return await client.get(
            f"/api/v1/series/{series_id}/books",
            params={"page": page, "size": size, "sort": sort, "order": order},
        )

    limit = max(1, min(limit, 500))
    cards, total = await _fetch_window(fetch, offset=offset, limit=limit, max_page_size=100)
    return SearchResult(
        total=total, limit=limit, offset=offset, books=[_summarize_card(c) for c in cards]
    )


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "List smart scopes"})
async def list_smart_scopes() -> list[dict]:
    """List smart scopes: saved searches whose book list updates itself. Each has an
    id, name, book count, and its `filter` (a BookOrbit filter group, the same form
    search_books' `filters.rules` takes). Use get_smart_scope_books for the books."""
    rows = await client.get("/api/v1/smart-scopes") or []
    return [
        {
            "id": s.get("id"),
            "name": s.get("name"),
            "book_count": s.get("bookCount"),
            "is_public": s.get("isPublic"),
            "is_owner": s.get("isOwner"),
            "filter": s.get("filter"),
        }
        for s in rows
        if isinstance(s, dict)
    ]


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Get smart scope books"}
)
async def get_smart_scope_books(
    scope_id: int,
    sort: str | None = None,
    order: Literal["asc", "desc"] = "asc",
    limit: int = 50,
    offset: int = 0,
) -> SearchResult:
    """List the books a smart scope currently matches, as trimmed summaries. Leave
    `sort` empty for the scope's own default order, or pass any search_books sort
    field. Get scope ids from list_smart_scopes."""
    limit = max(1, min(limit, QUERY_PAGE_SIZE_MAX))
    cards, total = await _books_window(
        offset=offset,
        limit=limit,
        sort=_sort_spec(sort, order) if sort else None,
        smart_scope_id=scope_id,
    )
    return SearchResult(
        total=total, limit=limit, offset=offset, books=[_summarize_card(c) for c in cards]
    )


LibraryReport = Literal[
    "summary",
    "genre-distribution",
    "language-distribution",
    "format-distribution",
    "storage-by-format",
    "top-authors",
    "top-series",
    "publication-decade",
    "publication-year-timeline",
    "page-count-distribution",
    "largest-books",
    "metadata-completeness",
    "library-metadata-completeness",
    "metadata-score-distribution",
    "metadata-freshness-gauge",
    "library-integrity-gauge",
    "books-added-over-time",
    "format-share-over-time",
    "genre-cooccurrence",
]


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Library statistics"})
async def get_library_statistics(
    report: LibraryReport = "summary",
    library_ids: list[int] | None = None,
    granularity: Literal["monthly", "yearly"] | None = None,
    range: Literal["last-year", "last-5-years", "all-time"] | None = None,
) -> dict:
    """BookOrbit's library statistics, one report per call: summary (totals),
    distributions (genre, language, format, storage, page count, publication
    decade/year, metadata score), top authors and series, largest books, metadata
    completeness and freshness, library integrity, genre co-occurrence, and books
    added over time (`granularity` monthly/yearly and `range` apply to that one).
    `library_ids` limits any report to some libraries. Returns {report, data}, with
    `data` as BookOrbit sends it."""
    params: dict[str, Any] = {}
    if library_ids:
        params["libraryIds"] = list(library_ids)
    if report == "books-added-over-time":
        if granularity:
            params["granularity"] = granularity
        if range:
            params["range"] = range
    elif granularity or range:
        raise BookOrbitError("granularity and range only apply to books-added-over-time.")
    data = await client.get(f"/api/v1/statistics/{report}", params=params)
    return {"report": report, "data": data}


# Reading reports that take a `days` window (UserDailyReadingQueryDto).
_DAYS_REPORTS = frozenset(
    (
        "daily-reading",
        "reading-heatmap",
        "reading-source-distribution",
        "peak-hours",
        "favorite-days",
        "completion-timeline",
        "progress-funnel",
        "completion-latency",
        "genre-reading-time",
        "reading-pace",
        "reading-survival",
        "completion-race",
        "session-archetypes",
        "author-genre-chord",
    )
)
# activity-overview, activity-calendar and activity-details/* exist too, but BookOrbit
# refuses API keys on them (API_KEY_ROUTE_FORBIDDEN), so they are not offered.
ReadingReport = Literal[
    "summary",
    "daily-reading",
    "reading-heatmap",
    "reading-source-distribution",
    "peak-hours",
    "favorite-days",
    "completion-timeline",
    "progress-funnel",
    "completion-latency",
    "genre-reading-time",
    "reading-pace",
    "reading-survival",
    "completion-race",
    "session-archetypes",
    "author-genre-chord",
]


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Reading statistics"})
async def get_reading_statistics(
    report: ReadingReport = "summary",
    days: int | None = None,
    library_ids: list[int] | None = None,
) -> dict:
    """Your reading statistics from BookOrbit's reading sessions, one report per
    call: summary, and daily reading, heatmap, reading sources, peak hours, favorite
    days, completion timeline, progress funnel, completion latency, time per genre,
    pace, survival, completion race, session archetypes and author/genre links.
    All but summary take a `days` window (1-3650). `library_ids` limits any report
    to some libraries. Returns {report, data}, with `data` as BookOrbit sends it."""
    params: dict[str, Any] = {}
    if library_ids:
        params["libraryIds"] = list(library_ids)
    if days is not None:
        if report not in _DAYS_REPORTS:
            raise BookOrbitError(f"`days` does not apply to {report}.")
        if not 1 <= days <= 3650:
            raise BookOrbitError("days must be between 1 and 3650.")
        params["days"] = days
    data = await client.get(f"/api/v1/user-statistics/{report}", params=params)
    return {"report": report, "data": data}


@mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Reading history"})
async def get_reading_history(
    book_id: int | None = None,
    year: int | None = None,
    quarter: int | None = None,
    outcomes: list[Literal["completed", "skimmed", "abandoned"]] | None = None,
    search: str = "",
    sort: Literal["newest", "oldest"] = "newest",
    limit: int = 50,
    offset: int = 0,
    include_summary: bool = True,
) -> dict:
    """Your reading history: each read-through (attempt) of a book with its dates,
    outcome (completed, skimmed, abandoned), read number, sessions, time spent,
    highlights and rating. Filter by `book_id`, `year` (and `quarter` 1-4),
    `outcomes`, or a title/author `search`. With `include_summary`, also returns
    totals for the period (reads, books, rereads, pages, time, records). With a
    `book_id`, also returns that book's reading-session stats. Returns {total,
    reads, summary?, sessions?}."""
    if quarter is not None and year is None:
        raise BookOrbitError("quarter needs a year.")
    period: dict[str, Any] = {}
    if year is not None:
        period["year"] = year
    if quarter is not None:
        period["quarter"] = quarter
    params: dict[str, Any] = {
        **period,
        "sort": sort,
        "offset": max(0, offset),
        "limit": max(1, min(limit, 200)),
    }
    if book_id is not None:
        params["bookId"] = book_id
    if outcomes:
        params["outcomes"] = list(outcomes)
    if search:
        params["search"] = search
    page = await client.get("/api/v1/reading-history", params=params)
    result: dict[str, Any] = {"total": page.get("total"), "reads": page.get("items") or []}
    if include_summary:
        result["summary"] = await client.get("/api/v1/reading-history/summary", params=period)
    if book_id is not None:
        sessions = await client.get(f"/api/v1/books/{book_id}/sessions")
        result["sessions"] = (sessions or {}).get("stats")
    return result


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Get highlights and notes"}
)
async def get_annotations(book_id: int, include_bookmarks: bool = True) -> dict:
    """Your highlights (with notes) and bookmarks in a book, in reading order where
    BookOrbit provides it. Returns {highlights:[{id, text, note, chapter, color,
    highlighted_at, starred}], bookmarks:[...]}."""
    rows = await client.get(f"/api/v1/books/{book_id}/annotations") or []
    result: dict[str, Any] = {
        "highlights": [
            {
                "id": a.get("id"),
                "text": a.get("text"),
                "note": a.get("note"),
                "chapter": a.get("chapterTitle"),
                "color": a.get("color"),
                "highlighted_at": a.get("highlightedAt") or a.get("createdAt"),
                "starred": a.get("starredAt") is not None,
            }
            for a in rows
            if isinstance(a, dict)
        ]
    }
    if include_bookmarks:
        result["bookmarks"] = await client.get(f"/api/v1/books/{book_id}/bookmarks") or []
    return result


# ---- Metadata refresh --------------------------------------------------------

_BULK_REFRESH_PATH = "/api/v1/books/bulk-refresh-metadata"
# Bulk refresh asks external providers for every book, so it can take a while.
METADATA_REFRESH_TIMEOUT = 600.0
REFRESH_PREVIEW_MAX = 10


async def _stream_bulk_refresh(
    body: dict[str, Any], total: int, ctx: Context | None
) -> dict[str, Any]:
    """POST a bulk refresh and read its server-sent events to the end: one event per
    book ({bookId, success, error?}), then {done: true, processed, failed}."""
    succeeded: list[int] = []
    failed: list[dict[str, Any]] = []
    final: dict[str, Any] = {}
    headers = {**client.auth_headers(), "Accept": "text/event-stream"}
    try:
        async with client._http.stream(
            "POST", _BULK_REFRESH_PATH, json=body, headers=headers, timeout=METADATA_REFRESH_TIMEOUT
        ) as resp:
            if resp.status_code >= 400:
                await resp.aread()
                raise _api_error("POST", _BULK_REFRESH_PATH, resp)
            async for line in resp.aiter_lines():
                if not line.startswith("data:"):
                    continue
                with suppress(json.JSONDecodeError):
                    event = json.loads(line[len("data:") :].strip())
                    if not isinstance(event, dict):
                        continue
                    if event.get("done"):
                        final = event
                    elif event.get("bookId") is not None:
                        if event.get("success"):
                            succeeded.append(event["bookId"])
                        else:
                            failed.append({"book_id": event["bookId"], "error": event.get("error")})
                        if ctx is not None:
                            await ctx.report_progress(
                                progress=len(succeeded) + len(failed), total=total
                            )
    except httpx.TimeoutException as exc:
        raise BookOrbitError(
            "The metadata refresh timed out; it may still be running on the server."
        ) from exc
    except httpx.TransportError as exc:
        raise BookOrbitError(f"Could not reach BookOrbit at {client._base_url}: {exc}") from exc
    return {
        "refreshed": succeeded,
        "failed": failed,
        "processed": final.get("processed", len(succeeded) + len(failed)),
        "completed": bool(final),
    }


@mcp.tool(annotations={"destructiveHint": True, "openWorldHint": True, "title": "Refresh metadata"})
async def refresh_metadata(
    book_ids: list[int] | None = None,
    preview: bool = True,
    ignore_cache: bool = False,
    selection: dict | None = None,
    expected_count: int | None = None,
    ctx: Context | None = None,
) -> dict:
    """Re-fetch books' metadata from BookOrbit's metadata providers, following the
    library's provider and field settings. Locked fields are never overwritten.

    With `preview` (the default) nothing is written: it returns what BookOrbit would
    set for each book (up to 10 books) and the providers' diagnostics. With
    preview=False it applies the refresh to every book, overwriting unlocked
    fields; on libraries with file writing enabled that also rewrites the book
    files. Lock curated fields with set_field_locks first. `ignore_cache` asks the
    providers live instead of using BookOrbit's metadata cache. Needs the
    library_edit_metadata permission. Returns {previews} or {refreshed, failed,
    processed, completed}.

    Instead of `book_ids`, `selection` targets every book matching search_books
    `query` and `filters` and/or `library_id` (or {"all": true}). With a selection,
    `preview` returns how many books match and a sample (preview single books with
    book_ids); apply with preview=False and `expected_count` set to that count. For
    a standing rule over whole libraries, see the metadata fetch job
    (run_metadata_fetch).
    """
    if selection:
        target = await _bulk_target(
            book_ids,
            selection,
            dry_run=preview,
            expected_count=expected_count,
            action="refresh metadata from providers",
        )
        if target.dry_run is not None:
            return {"preview": True, **target.dry_run}
    elif not book_ids:
        raise BookOrbitError("Pass at least one book id, or a selection.")
    elif preview:
        if len(book_ids) > REFRESH_PREVIEW_MAX:
            raise BookOrbitError(
                f"Preview at most {REFRESH_PREVIEW_MAX} books per call (each asks the providers)."
            )
        previews = []
        for book_id in book_ids:
            try:
                previews.append(
                    {
                        "book_id": book_id,
                        **await client.post(
                            f"/api/v1/books/{book_id}/refresh-metadata", params={"preview": "true"}
                        ),
                    }
                )
            except BookOrbitError as exc:
                previews.append({"book_id": book_id, "error": str(exc)})
        return {"preview": True, "previews": previews}
    else:
        target = Target(book_ids=list(book_ids), matched=len(book_ids))
    body = {**target.body(), **({"ignoreCache": True} if ignore_cache else {})}
    result = {"preview": False, **await _stream_bulk_refresh(body, target.matched, ctx)}
    if target.selection is not None:
        result["matched"] = target.matched
    return result


# ---- Library-wide metadata fetch job (/book-metadata-fetch) -----------------
#
# BookOrbit queues books that match a rule (low metadata score, missing fields, never
# fetched) and fetches their metadata in the background, one book at a time. The
# rule is global, with optional per-library overrides. Every route needs the
# manage_metadata_config permission.

_FETCH_PATH = "/api/v1/book-metadata-fetch"
# ALL_METADATA_FIELDS: what the missingFields condition can look for.
FETCH_MISSING_FIELDS = (
    "title",
    "subtitle",
    "description",
    "cover",
    "audioCover",
    "authors",
    "publisher",
    "isbn",
    "publishedYear",
    "language",
    "pageCount",
    "communityRating",
    "seriesName",
    "seriesIndex",
    "genres",
    "narrators",
    "duration",
    "abridged",
)
_CONDITION_KEYS: dict[str, frozenset[str]] = {
    "scoreThreshold": frozenset(("enabled", "threshold")),
    "missingFields": frozenset(("enabled", "fields")),
    "neverFetched": frozenset(("enabled",)),
}
FETCH_PREVIEW_BOOKS_MAX = 24
FETCH_FAILED_PAGE_MAX = 100
_OVERRIDE_KEYS = ("enabled", "triggerOnImport", "conditions")


def _validate_conditions(conditions: Any) -> dict[str, Any]:
    """Validate fetch-rule condition changes given to a tool: any subset of the
    conditions and their keys. Rules read back from the server are not re-checked,
    so a newer server's extra missing-field names pass through."""
    if not isinstance(conditions, dict):
        raise BookOrbitError(
            'conditions takes {"scoreThreshold": {"enabled", "threshold"}, '
            '"missingFields": {"enabled", "fields"}, "neverFetched": {"enabled"}}.'
        )
    bad = sorted(set(conditions) - set(_CONDITION_KEYS))
    if bad:
        raise _unknown_fields_error("condition(s)", bad, _CONDITION_KEYS)
    out: dict[str, Any] = {}
    for name, keys in _CONDITION_KEYS.items():
        cond = conditions.get(name)
        if cond is None:
            continue
        if not isinstance(cond, dict):
            raise BookOrbitError(f"conditions.{name} must be an object.")
        bad = sorted(set(cond) - keys)
        if bad:
            raise _unknown_fields_error(f"conditions.{name} key(s)", bad, keys)
        if "enabled" in cond and not isinstance(cond["enabled"], bool):
            raise BookOrbitError(f"conditions.{name}.enabled must be true or false.")
        if "threshold" in cond:
            t = cond["threshold"]
            if not isinstance(t, int) or isinstance(t, bool) or not 0 <= t <= 100:
                raise BookOrbitError("conditions.scoreThreshold.threshold must be 0 to 100.")
        if "fields" in cond:
            fields = cond["fields"]
            if not isinstance(fields, list):
                raise BookOrbitError("conditions.missingFields.fields must be a list.")
            bad = sorted(set(fields) - set(FETCH_MISSING_FIELDS))
            if bad:
                raise _unknown_fields_error("missing field(s)", bad, FETCH_MISSING_FIELDS)
        out[name] = dict(cond)
    return out


def _merge_conditions(base: dict[str, Any] | None, change: dict[str, Any]) -> dict[str, Any]:
    """Merge condition changes into existing ones, one condition at a time."""
    merged = {k: dict(v) for k, v in (base or {}).items() if k in _CONDITION_KEYS}
    for name, cond in change.items():
        merged[name] = {**merged.get(name, {}), **cond}
    return merged


def _fetch_config_body(config: dict[str, Any]) -> dict[str, Any]:
    """Keep only the keys UpdateBookMetadataFetchConfigDto accepts."""
    return {
        "enabled": config.get("enabled"),
        "triggerOnImport": config.get("triggerOnImport"),
        "conditions": {
            k: dict(v) for k, v in (config.get("conditions") or {}).items() if k in _CONDITION_KEYS
        },
    }


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Metadata fetch status"}
)
async def get_metadata_fetch_status() -> dict:
    """Status of BookOrbit's library-wide metadata fetch job: books queued,
    processing and failed, whether the queue is paused, and the current run's
    progress (sessionTotal, sessionDone, currentItemName). Needs the
    manage_metadata_config permission."""
    return await client.get(f"{_FETCH_PATH}/status") or {}


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Metadata fetch config"}
)
async def get_metadata_fetch_config(library_id: int | None = None) -> dict:
    """The metadata fetch job's rule: which books get queued for a metadata fetch.

    A rule is {enabled, triggerOnImport, conditions}. A book qualifies when any
    enabled condition holds: scoreThreshold (metadata score below `threshold`,
    0-100), missingFields (lacks any of `fields`) or neverFetched. Without
    `library_id`, returns {global, libraries: [{libraryId, libraryName, effective
    rule, override, lastRunAt, lastQueuedCount}]}; with it, that library's effective
    rule, its override (null = inherits the global rule) and last run. Needs the
    manage_metadata_config permission.
    """
    if library_id is not None:
        return await client.get(f"{_FETCH_PATH}/config/libraries/{library_id}") or {}
    return {
        "global": await client.get(f"{_FETCH_PATH}/config") or {},
        "libraries": await client.get(f"{_FETCH_PATH}/config/libraries") or [],
    }


@mcp.tool(annotations={"idempotentHint": True, "title": "Update metadata fetch config"})
async def update_metadata_fetch_config(
    library_id: int | None = None,
    enabled: bool | None = None,
    trigger_on_import: bool | None = None,
    conditions: dict | None = None,
    reset: bool = False,
) -> dict:
    """Change the metadata fetch job's rule, globally or for one library. Only what
    you pass changes; the rest is kept.

    With `enabled` and `trigger_on_import` both on, newly imported books that match
    are queued automatically; manual runs (run_metadata_fetch) ignore both
    switches. `conditions` takes any of {"scoreThreshold": {"enabled":
    bool, "threshold": 0-100}, "missingFields": {"enabled": bool, "fields":
    [...]}, "neverFetched": {"enabled": bool}}, merged per condition. Missing
    fields: title, subtitle, description, cover, audioCover, authors, publisher,
    isbn, publishedYear, language, pageCount, communityRating, seriesName,
    seriesIndex, genres, narrators, duration, abridged.

    With `library_id`, the change is stored as that library's override of the
    global rule; `reset=True` drops the override so the library inherits the
    global rule again. Changing the rule queues nothing by itself (see
    run_metadata_fetch), but with trigger_on_import new imports are fetched and
    written automatically. Needs the manage_metadata_config permission. Returns the
    updated rule.
    """
    change = _validate_conditions(conditions) if conditions is not None else None
    if reset:
        if library_id is None:
            raise BookOrbitError("reset only applies to a library override; pass library_id.")
        if enabled is not None or trigger_on_import is not None or conditions is not None:
            raise BookOrbitError("reset drops the whole override; pass nothing else with it.")
        return await client.put(f"{_FETCH_PATH}/config/libraries/{library_id}", json={}) or {}
    if enabled is None and trigger_on_import is None and not change:
        raise BookOrbitError("Pass at least one of enabled, trigger_on_import, conditions.")

    if library_id is None:
        config = _fetch_config_body(await client.get(f"{_FETCH_PATH}/config") or {})
        if enabled is not None:
            config["enabled"] = enabled
        if trigger_on_import is not None:
            config["triggerOnImport"] = trigger_on_import
        if change:
            config["conditions"] = _merge_conditions(config["conditions"], change)
        return await client.put(f"{_FETCH_PATH}/config", json=config) or {}

    current = await client.get(f"{_FETCH_PATH}/config/libraries/{library_id}") or {}
    override = dict(current.get("override") or {})
    override = {k: v for k, v in override.items() if k in _OVERRIDE_KEYS}
    if enabled is not None:
        override["enabled"] = enabled
    if trigger_on_import is not None:
        override["triggerOnImport"] = trigger_on_import
    if change:
        override["conditions"] = _merge_conditions(override.get("conditions"), change)
    return await client.put(f"{_FETCH_PATH}/config/libraries/{library_id}", json=override) or {}


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Preview metadata fetch"}
)
async def preview_metadata_fetch(
    conditions: dict | None = None,
    library_ids: list[int] | None = None,
    sample: int = 0,
) -> dict:
    """Preview which books a metadata fetch rule would queue, without queueing any.

    `conditions` (same shape as update_metadata_fetch_config) is merged onto the
    global rule's conditions, so you can try a change before saving it; omit it to
    preview the global rule as it is. Per-library overrides are not applied here
    (run_metadata_fetch with dry_run shows those). `library_ids` limits the scope
    (default: every library). Returns {conditions, breakdown: {total, matching,
    neverFetched, lowScore, missingAny, missingByField, withAudio, scoreBins,
    unscored}} and, with `sample` (1-24), {books: [{bookId, title, author,
    metadataScore, neverFetched, missingFields, ...}]}. Each condition is counted on
    its own whether or not it is enabled; `matching` honours the switches and
    includes books already queued. Needs the manage_metadata_config permission.
    """
    if not 0 <= sample <= FETCH_PREVIEW_BOOKS_MAX:
        raise BookOrbitError(f"sample must be 0 to {FETCH_PREVIEW_BOOKS_MAX}.")
    base = _fetch_config_body(await client.get(f"{_FETCH_PATH}/config") or {})["conditions"]
    if conditions is not None:
        base = _merge_conditions(base, _validate_conditions(conditions))
    scope: dict[str, Any] = {"conditions": base}
    if library_ids:
        scope["libraryIds"] = list(library_ids)
    out: dict[str, Any] = {
        "conditions": base,
        "breakdown": await client.post(f"{_FETCH_PATH}/preview-breakdown", json=scope) or {},
    }
    if sample:
        books = (
            await client.post(f"{_FETCH_PATH}/preview-books", json={**scope, "limit": sample}) or {}
        )
        out["books"] = books.get("items") or []
    return out


@mcp.tool(
    annotations={"destructiveHint": True, "openWorldHint": True, "title": "Run metadata fetch"}
)
async def run_metadata_fetch(
    library_id: int | None = None,
    ignore_cache: bool = False,
    dry_run: bool = True,
) -> dict:
    """Queue every book matching the metadata fetch rule (each library's effective
    rule) for a background metadata fetch, in all libraries or one.

    With `dry_run` (the default) nothing is queued: it returns how many books each
    library's rule matches right now, which is the most a run would queue. A run
    uses the rule's conditions even where the rule is not `enabled` (that switch
    only gates fetches on import). With dry_run=False the books are queued and
    BookOrbit fetches and writes their metadata in the background, one book at a
    time: unlocked fields are overwritten per the metadata preferences and, on
    libraries with file writing enabled, the book files are rewritten. Lock curated
    fields with set_field_locks first. A run also resumes a paused queue.
    `ignore_cache` asks the providers live instead of using BookOrbit's metadata
    cache. Follow it with get_metadata_fetch_status; stop it with
    control_metadata_fetch("cancel"). Needs the manage_metadata_config permission.
    Returns {dry_run, libraries: [{libraryId, libraryName, enabled, matching}],
    total} or {queued}.
    """
    if not dry_run:
        path = f"{_FETCH_PATH}/run" + (f"/{library_id}" if library_id is not None else "")
        body = {"ignoreCache": True} if ignore_cache else {}
        result = await client.post(path, json=body) or {}
        return {"dry_run": False, "library_id": library_id, "queued": result.get("queued", 0)}

    entries = await client.get(f"{_FETCH_PATH}/config/libraries") or []
    if library_id is not None:
        entries = [e for e in entries if e.get("libraryId") == library_id]
        if not entries:
            raise BookOrbitError(
                f"Unknown book library id {library_id}. Use list_libraries to find ids."
            )
    libraries = []
    for entry in entries:
        conditions = _fetch_config_body(entry)["conditions"]
        counted = (
            await client.post(
                f"{_FETCH_PATH}/preview-count",
                json={"conditions": conditions, "libraryId": entry.get("libraryId")},
            )
            or {}
        )
        libraries.append(
            {
                "libraryId": entry.get("libraryId"),
                "libraryName": entry.get("libraryName"),
                "enabled": entry.get("enabled"),
                "matching": counted.get("count", 0),
            }
        )
    return {
        "dry_run": True,
        "libraries": libraries,
        "total": sum(lib["matching"] for lib in libraries),
        "next_step": "To queue them, call again with dry_run=false.",
    }


_FETCH_ACTIONS = {
    "pause": "pause",
    "resume": "resume",
    "cancel": "cancel",
    "retry_failed": "retry-failed",
}


@mcp.tool(annotations={"title": "Control metadata fetch"})
async def control_metadata_fetch(
    action: Literal["pause", "resume", "cancel", "retry_failed"],
) -> dict:
    """Control the metadata fetch queue. `pause` stops after the current book;
    `resume` continues; `cancel` pauses and drops every queued book (failed ones
    stay listed); `retry_failed` queues the failed books again. Needs the
    manage_metadata_config permission. Returns BookOrbit's answer ({paused},
    {cancelled} or {requeued})."""
    if action not in _FETCH_ACTIONS:
        raise BookOrbitError(f"action must be one of: {', '.join(_FETCH_ACTIONS)}.")
    return await client.post(f"{_FETCH_PATH}/{_FETCH_ACTIONS[action]}", json={}) or {}


@mcp.tool(
    annotations={"readOnlyHint": True, "idempotentHint": True, "title": "Metadata fetch failures"}
)
async def get_metadata_fetch_failures(page: int = 1, limit: int = 50) -> dict:
    """Books the metadata fetch job failed on, oldest first: {items: [{bookId,
    title, libraryName, error, httpStatus, failedAt}], total, page, limit}. Pages
    start at 1; `limit` is at most 100. Retry them with
    control_metadata_fetch("retry_failed"). Needs the manage_metadata_config
    permission."""
    params = {"page": max(1, page), "limit": max(1, min(limit, FETCH_FAILED_PAGE_MAX))}
    return await client.get(f"{_FETCH_PATH}/failed", params=params) or {}


def main() -> None:
    """Console entry point. Transport is selectable via env: defaults to a
    long-lived HTTP server; set MCP_TRANSPORT=stdio for a local process that an
    MCP host (Claude Desktop/Code) launches directly."""
    configure_logging()
    transport = os.environ.get("MCP_TRANSPORT", "http")
    if transport == "stdio":
        log.info("starting bookorbit mcp server", transport="stdio", bookorbit_url=BASE_URL)
        mcp.run()  # stdio
    else:
        host = os.environ.get("MCP_HOST", "127.0.0.1")
        port = int(os.environ.get("MCP_PORT", "8000"))
        path = os.environ.get("MCP_PATH", "/mcp")
        log.info(
            "starting bookorbit mcp server",
            transport="http",
            host=host,
            port=port,
            path=path,
            bookorbit_url=BASE_URL,
        )
        mcp.run(transport="http", host=host, port=port, path=path)


if __name__ == "__main__":
    main()
