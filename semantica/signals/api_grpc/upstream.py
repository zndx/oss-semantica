"""One HTTP call for a family method, with the shared error mapper."""

from __future__ import annotations

import logging
import time
import urllib.parse
from typing import Any

import grpc

from semantica.signals.api_grpc.errors import map_upstream, may_retry
from semantica.signals.api_grpc.metrics import (
    latency_ms,
    requests_total,
    resource_exhausted_total,
    unauthenticated_total,
    upstream_unavailable_total,
)

log = logging.getLogger("semantica.signals.api_grpc")

# HTTP field caps from RecordDecisionRequest and the caller-metadata rules.
_LIMITS = {
    "x-signals-project": 200,
    "x-signals-agent": 200,
    "x-signals-run-id": 80,
    "x-signals-tx-id": 80,
}


def query_string(params: dict[str, object]) -> str:
    """Omit null and blank query values. Zero is a real value and stays."""
    items = [
        (key, value)
        for key, value in params.items()
        if value is not None and value != ""
    ]
    if not items:
        return ""
    return "?" + urllib.parse.urlencode(items)


def quote_iri(value: str) -> str:
    """Encode a path IRI without breaking `:path` routes.

    Slashes stay so ``/{ontology_uri:path}/toggle`` can see the suffix.
    ``#`` is encoded so the client does not drop it as a fragment.
    """
    return urllib.parse.quote(value, safe="/:@")


class CallerRejected(Exception):
    """Metadata failed the length or mutation-project check. No HTTP call."""

    def __init__(self, message: str) -> None:
        self.message = message
        super().__init__(message)


def _metadata(context) -> dict[str, str]:
    found: dict[str, str] = {}
    for item in context.invocation_metadata() or []:
        found[str(item[0]).lower()] = str(item[1])
    return found


def caller_headers(context, *, require_project: bool) -> dict[str, str]:
    """Strip and cap the four caller headers. Missing project blocks a write."""
    raw = _metadata(context)
    headers: dict[str, str] = {}
    for key, limit in _LIMITS.items():
        value = raw.get(key, "").strip()
        if len(value) > limit:
            raise CallerRejected(f"{key} exceeds {limit} characters")
        if value:
            headers[key] = value
    if require_project and "x-signals-project" not in headers:
        raise CallerRejected("x-signals-project is required")
    return headers


def http_timeout(context, cap: float) -> float:
    """Peer deadline wins, minus 5 s, and never above the route cap.

    A deadline under 6 s still gets a 1 s timeout so the call can fail
    with a status instead of a zero wait.
    """
    remaining = getattr(context, "time_remaining", None)
    if not callable(remaining):
        return cap
    try:
        value = remaining()
    except Exception:
        return cap
    if value is None:
        return cap
    return max(1.0, min(float(value) - 5.0, cap))


def _count(mapped, rpc: str) -> None:
    if mapped.code == grpc.StatusCode.UNAVAILABLE:
        upstream_unavailable_total.inc()
    elif mapped.code == grpc.StatusCode.UNAUTHENTICATED:
        unauthenticated_total.inc()
    elif mapped.code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        resource_exhausted_total.inc(method=rpc)


def _abort(context, code: grpc.StatusCode, message: str) -> None:
    context.abort(code, message)


def call_upstream(
    api,
    context,
    *,
    method: str,
    path: str,
    payload: dict | None,
    cap: float,
    service: str,
    rpc: str,
    require_project: bool,
) -> tuple[int, Any]:
    """Call HTTP once. A refused GET may retry before the status line."""
    started = time.perf_counter()
    code_name = grpc.StatusCode.OK.name
    try:
        headers = caller_headers(context, require_project=require_project)
        if headers:
            log.info(
                "%s/%s caller project=%s agent=%s",
                service,
                rpc,
                headers.get("x-signals-project", ""),
                headers.get("x-signals-agent", ""),
            )
        timeout = http_timeout(context, cap)

        def attempt():
            return api.call(
                method,
                path,
                payload,
                timeout=timeout,
                headers=headers,
            )

        try:
            return attempt()
        except Exception as exc:
            if not may_retry(method, exc):
                raise
            return attempt()
    except CallerRejected as exc:
        code_name = grpc.StatusCode.INVALID_ARGUMENT.name
        _abort(context, grpc.StatusCode.INVALID_ARGUMENT, exc.message)
    except Exception as exc:
        mapped = map_upstream(exc)
        code_name = mapped.code.name
        _count(mapped, rpc)
        _abort(context, mapped.code, mapped.message)
    finally:
        requests_total.inc(service=service, method=rpc, code=code_name)
        latency_ms.observe((time.perf_counter() - started) * 1000.0)
    raise RuntimeError("upstream abort did not raise")
