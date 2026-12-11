"""HTTP client the lattice engine uses to reach Semantica.

The engine does not share the Explorer process, so ontology search,
forward chaining, ingest, and decision writes go through the API. An
API key on both processes is how this client authenticates. A browser
login cookie is not available to the engine.
"""

from __future__ import annotations

import contextvars
import json
import os
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

_STATUS_TEXT_LIMIT = 1024


def http_base() -> str:
    return (os.environ.get("SEMANTICA_HTTP_URL") or "http://127.0.0.1:8070").rstrip("/")


# Caller attribute, JSON field, HTTP header, child-process environment.
CALLER_FIELDS = (
    ("project", "caller_project", "x-signals-project", "SEMANTICA_CALLER_PROJECT"),
    ("agent", "caller_agent", "x-signals-agent", "SEMANTICA_CALLER_AGENT"),
    ("run_id", "run_id", "x-signals-run-id", "SEMANTICA_CALLER_RUN_ID"),
    ("tx_id", "tx_id", "x-signals-tx-id", "SEMANTICA_CALLER_TX_ID"),
)


def caller_body_from_environ() -> dict[str, str]:
    """JSON fields for the caller identity in this process environment."""
    body: dict[str, str] = {}
    for _attr, field, _header, env_name in CALLER_FIELDS:
        value = (os.environ.get(env_name) or "").strip()
        if value:
            body[field] = value
    return body


def caller_environ(caller: Any) -> dict[str, str]:
    """Environment entries for the metadata-winning caller, omitting blanks."""
    env: dict[str, str] = {}
    for attr, _field, _header, env_name in CALLER_FIELDS:
        value = str(getattr(caller, attr, "") or "").strip()
        if value:
            env[env_name] = value
    return env


# Header name to the HTTP max. A longer value is INVALID_ARGUMENT.
CALLER_HEADER_LIMITS = {
    "x-signals-project": 200,
    "x-signals-agent": 200,
    "x-signals-run-id": 80,
    "x-signals-tx-id": 80,
}

# Set for one RPC. Unset keeps the process environment, which is how the
# MCP child forwards its caller. A set value, even empty, wins so a peer
# does not inherit that environment.
_caller_headers: contextvars.ContextVar[dict[str, str] | None] = contextvars.ContextVar(
    "semantica_lattice_caller_headers",
    default=None,
)


def caller_from_context(context) -> dict[str, str]:
    """Caller headers on this RPC. Blank values are dropped."""
    found: dict[str, str] = {}
    metadata = getattr(context, "invocation_metadata", None)
    items = metadata() if callable(metadata) else None
    for item in items or []:
        name = str(item[0]).lower()
        if name not in CALLER_HEADER_LIMITS:
            continue
        value = str(item[1]).strip()
        if value:
            found[name] = value
    return found


def caller_limit_error(headers: dict[str, str]) -> str:
    """Header name that exceeds the HTTP max, or an empty string."""
    for name, limit in CALLER_HEADER_LIMITS.items():
        if len(headers.get(name, "")) > limit:
            return name
    return ""


@contextmanager
def forwarded_caller(headers: dict[str, str]):
    token = _caller_headers.set(dict(headers))
    try:
        yield
    finally:
        _caller_headers.reset(token)


def _headers(caller_headers: dict[str, str] | None = None) -> dict[str, str]:
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    key = (os.environ.get("SEMANTICA_API_KEY") or "").strip()
    if key:
        headers["X-API-Key"] = key
    # An explicit map wins. Otherwise one RPC may have bound the context var.
    # None keeps SEMANTICA_CALLER_*. A dict, including {}, does not.
    if caller_headers is None:
        caller_headers = _caller_headers.get()
    if caller_headers is None:
        for _attr, _field, header, env_name in CALLER_FIELDS:
            value = (os.environ.get(env_name) or "").strip()
            if value:
                headers[header] = value
        return headers
    for header, value in caller_headers.items():
        text = str(value or "").strip()
        if text:
            headers[header] = text
    return headers


def _qs(params: list[tuple[str, str]]) -> str:
    if not params:
        return ""
    return "?" + urllib.parse.urlencode(params)


def _truncate_utf8(text: str, limit: int = _STATUS_TEXT_LIMIT) -> str:
    raw = text.encode("utf-8")
    if len(raw) <= limit:
        return text
    return raw[:limit].decode("utf-8", errors="ignore")


def status_text(detail: Any) -> str:
    """Compact JSON for a list or dict, else the string, capped at 1024 bytes."""
    if isinstance(detail, (list, dict)):
        text = json.dumps(detail, separators=(",", ":"), default=str)
    elif detail is None:
        text = ""
    else:
        text = str(detail)
    return _truncate_utf8(text)


def _http_detail(raw: bytes) -> Any:
    text = raw.decode("utf-8", errors="replace")
    if not text:
        return ""
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return text
    if isinstance(parsed, dict) and "detail" in parsed:
        return parsed["detail"]
    return text


@dataclass(frozen=True)
class RawBody:
    """Non-JSON 2xx body. ``body`` is the exact bytes, not a decoded document."""

    body: bytes
    content_disposition: str
    media_type: str


class HttpError(Exception):
    """Non-2xx from the HTTP process. The code is an attribute, not message text."""

    def __init__(self, http_status: int, detail: Any) -> None:
        self.http_status = int(http_status)
        self.detail = status_text(detail)
        super().__init__(self.detail)


class SemanticaApi:
    """Small urllib client. Tests pass a stand-in with the same methods."""

    def __init__(self, base: str | None = None, timeout: float = 60.0) -> None:
        self.base = (base or http_base()).rstrip("/")
        self.timeout = timeout

    def call(
        self,
        method: str,
        path: str,
        payload: dict | None = None,
        timeout: float | None = None,
        headers: dict[str, str] | None = None,
        *,
        data: bytes | None = None,
        content_type: str | None = None,
        raw: bool = False,
    ) -> tuple[int, Any]:
        wait = self.timeout if timeout is None else timeout
        if data is not None:
            body: bytes | None = data
        elif payload is None:
            body = None
        else:
            body = json.dumps(payload).encode()
        request_headers = _headers(headers)
        if content_type is not None:
            request_headers["Content-Type"] = content_type
        if raw:
            request_headers["Accept"] = "*/*"
        request = urllib.request.Request(
            self.base + path,
            data=body,
            method=method,
            headers=request_headers,
        )
        try:
            with urllib.request.urlopen(request, timeout=wait) as response:
                downloaded = response.read()
                status = int(response.status)
                if raw:
                    header_map = response.headers
                    disposition = header_map.get("Content-Disposition") or ""
                    media = header_map.get("Content-Type") or ""
                    return status, RawBody(
                        downloaded or b"", str(disposition), str(media)
                    )
        except urllib.error.HTTPError as exc:
            downloaded = exc.read() if exc.fp is not None else b""
            raise HttpError(int(exc.code), _http_detail(downloaded)) from exc
        if not downloaded:
            return status, None
        return status, json.loads(downloaded.decode())

    def search_nodes(
        self, query: str, limit: int = 8, node_type: str | None = None
    ) -> Any:
        filters = {"type": node_type} if node_type else {}
        _, body = self.call(
            "POST",
            "/api/graph/search",
            {"query": query, "limit": limit, "filters": filters},
        )
        return body

    def get_node(self, node_id: str, *, headers: dict[str, str] | None = None) -> Any:
        quoted = urllib.request.quote(node_id, safe="")
        _, body = self.call("GET", f"/api/graph/node?node_id={quoted}", headers=headers)
        return body

    def list_nodes(
        self,
        *,
        node_type: str | None = None,
        search: str | None = None,
        bbox: str | None = None,
        skip: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        # The Python argument is sent as the type query key.
        params: list[tuple[str, str]] = []
        if node_type is not None:
            params.append(("type", node_type))
        if search is not None:
            params.append(("search", search))
        if bbox is not None:
            params.append(("bbox", bbox))
        if skip is not None:
            params.append(("skip", str(skip)))
        if limit is not None:
            params.append(("limit", str(limit)))
        if cursor is not None:
            params.append(("cursor", cursor))
        _, body = self.call("GET", "/api/graph/nodes" + _qs(params), headers=headers)
        return body

    def list_edges(
        self,
        *,
        edge_type: str | None = None,
        source: str | None = None,
        target: str | None = None,
        skip: int | None = None,
        limit: int | None = None,
        cursor: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        params: list[tuple[str, str]] = []
        if edge_type is not None:
            params.append(("type", edge_type))
        if source is not None:
            params.append(("source", source))
        if target is not None:
            params.append(("target", target))
        if skip is not None:
            params.append(("skip", str(skip)))
        if limit is not None:
            params.append(("limit", str(limit)))
        if cursor is not None:
            params.append(("cursor", cursor))
        _, body = self.call("GET", "/api/graph/edges" + _qs(params), headers=headers)
        return body

    def get_neighbors(
        self,
        node_id: str,
        *,
        depth: int | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        quoted = urllib.parse.quote(node_id, safe="")
        params: list[tuple[str, str]] = []
        if depth is not None:
            params.append(("depth", str(depth)))
        _, body = self.call(
            "GET",
            f"/api/graph/node/{quoted}/neighbors" + _qs(params),
            headers=headers,
        )
        return body

    def find_path(
        self,
        source: str,
        target: str,
        *,
        algorithm: str | None = None,
        directed: bool | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        params = [("source", source), ("target", target)]
        if algorithm is not None:
            params.append(("algorithm", algorithm))
        if directed is not None:
            params.append(("directed", "true" if directed else "false"))
        _, body = self.call("GET", "/api/graph/path" + _qs(params), headers=headers)
        return body

    def search_graph(
        self,
        query: str,
        *,
        limit: int | None = None,
        node_type: str | None = None,
        min_confidence: float | None = None,
        tags: list[str] | None = None,
        anchor_node: str | None = None,
        max_hops: int | None = None,
        rank_by: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        filters: dict[str, Any] = {}
        if node_type is not None:
            filters["type"] = node_type
        if min_confidence is not None:
            filters["min_confidence"] = min_confidence
        if tags:
            filters["tags"] = list(tags)
        payload: dict[str, Any] = {"query": query, "filters": filters}
        if limit is not None:
            payload["limit"] = limit
        if anchor_node is not None:
            payload["anchor_node"] = anchor_node
        if max_hops is not None:
            payload["max_hops"] = max_hops
        if rank_by is not None:
            payload["rank_by"] = rank_by
        _, body = self.call("POST", "/api/graph/search", payload, headers=headers)
        return body

    def distance_matrix(
        self,
        node_ids: list[str],
        *,
        metric: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        payload: dict[str, Any] = {"node_ids": list(node_ids)}
        if metric is not None:
            payload["metric"] = metric
        _, body = self.call(
            "POST", "/api/graph/distance-matrix", payload, headers=headers
        )
        return body

    def semantic_neighborhood(
        self,
        node_id: str,
        *,
        top_k: int | None = None,
        min_similarity: float | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        params = [("node_id", node_id)]
        if top_k is not None:
            params.append(("top_k", str(top_k)))
        if min_similarity is not None:
            params.append(("min_similarity", str(min_similarity)))
        _, body = self.call(
            "GET",
            "/api/graph/semantic-neighborhood" + _qs(params),
            headers=headers,
        )
        return body

    def graph_stats(self, *, headers: dict[str, str] | None = None) -> Any:
        _, body = self.call("GET", "/api/graph/stats", headers=headers)
        return body

    def forward_chain(
        self, facts: list[str], rules: list[str], apply_to_graph: bool = False
    ) -> Any:
        _, body = self.call(
            "POST",
            "/api/reason",
            {
                "facts": facts,
                "rules": rules,
                "mode": "forward",
                "apply_to_graph": apply_to_graph,
            },
        )
        return body

    def load_ontology(self, content: str, fmt: str, name: str) -> Any:
        _, body = self.call(
            "POST",
            "/api/ontology/load",
            {"content": content, "format": fmt, "name": name},
        )
        return body

    def record_decision(self, payload: dict) -> Any:
        _, body = self.call("POST", "/api/decisions", payload)
        return body

    def link_decisions(self, source_id: str, target_id: str, relationship: str) -> Any:
        _, body = self.call(
            "POST",
            "/api/decisions/link",
            {
                "source_id": source_id,
                "target_id": target_id,
                "relationship": relationship,
            },
        )
        return body

    def find_precedents(self, scenario: str, limit: int = 5) -> Any:
        quoted = urllib.request.quote(scenario, safe="")
        _, body = self.call(
            "GET", f"/api/decisions/precedents?scenario={quoted}&limit={limit}"
        )
        return body

    def explain(self, decision_id: str) -> Any:
        quoted = urllib.request.quote(decision_id, safe="")
        _, body = self.call("GET", f"/api/decisions/{quoted}/explain")
        return body
