"""HTTP client the lattice engine uses to reach Semantica.

The engine does not share the Explorer process, so ontology search,
forward chaining, ingest, and decision writes go through the API. An
API key on both processes is how this client authenticates. A browser
login cookie is not available to the engine.
"""

from __future__ import annotations

import errno
import json
import os
import urllib.error
import urllib.request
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


def _headers() -> dict[str, str]:
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    key = (os.environ.get("SEMANTICA_API_KEY") or "").strip()
    if key:
        headers["X-API-Key"] = key
    for _attr, _field, header, env_name in CALLER_FIELDS:
        value = (os.environ.get(env_name) or "").strip()
        if value:
            headers[header] = value
    return headers


def status_text(detail: Any) -> str:
    """gRPC status message: compact JSON for a list or dict, else the string."""
    if isinstance(detail, (list, dict)):
        text = json.dumps(detail, separators=(",", ":"), default=str)
    elif detail is None:
        text = ""
    else:
        text = str(detail)
    return text[:_STATUS_TEXT_LIMIT]


def analytics_partial(status: int) -> bool:
    """207 is success. Analytics sets partial from this check alone."""
    return status == 207


def _http_detail(raw: bytes) -> Any:
    text = raw.decode("utf-8", errors="replace")
    if len(text) > 8192:
        text = text[:8192]
    if not text:
        return ""
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        return text
    if isinstance(parsed, dict) and "detail" in parsed:
        return parsed["detail"]
    return text


def _connection_refused(exc: BaseException) -> bool:
    reason: Any = exc
    if isinstance(exc, urllib.error.URLError):
        reason = exc.reason
    if isinstance(reason, ConnectionRefusedError):
        return True
    return isinstance(reason, OSError) and reason.errno == errno.ECONNREFUSED


class HttpError(Exception):
    """Non-2xx from the HTTP process. The code is an attribute, not message text."""

    def __init__(self, http_status: int, detail: Any) -> None:
        self.http_status = int(http_status)
        self.detail = detail
        super().__init__(status_text(detail))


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
    ) -> tuple[int, Any]:
        wait = self.timeout if timeout is None else timeout
        # A refused GET never reached the route. Retry it once. Writes do not.
        refused_retry = method.upper() == "GET"
        while True:
            body = None if payload is None else json.dumps(payload).encode()
            request = urllib.request.Request(
                self.base + path,
                data=body,
                method=method,
                headers=_headers(),
            )
            try:
                with urllib.request.urlopen(request, timeout=wait) as response:
                    raw = response.read()
                    status = int(response.status)
            except urllib.error.HTTPError as exc:
                raw = exc.read() if exc.fp is not None else b""
                raise HttpError(int(exc.code), _http_detail(raw)) from exc
            except urllib.error.URLError as exc:
                if refused_retry and _connection_refused(exc):
                    refused_retry = False
                    continue
                raise
            if not raw:
                return status, None
            return status, json.loads(raw.decode())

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

    def get_node(self, node_id: str) -> Any:
        quoted = urllib.request.quote(node_id, safe="")
        _, body = self.call("GET", f"/api/graph/node?node_id={quoted}")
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
