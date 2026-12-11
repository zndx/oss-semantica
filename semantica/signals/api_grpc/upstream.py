"""HTTP call shared by family servicers. Not itself a registered service."""

from __future__ import annotations

import logging
import time
from typing import Any
import urllib.parse
from urllib.parse import urlencode

import grpc
from google.protobuf.json_format import ParseDict
from google.protobuf.struct_pb2 import Struct

from semantica.signals.api_grpc.errors import map_upstream, may_retry
from semantica.signals.api_grpc.metrics import (
    latency_ms,
    requests_total,
    resource_exhausted_total,
    unauthenticated_total,
    upstream_unavailable_total,
)

log = logging.getLogger("semantica.signals.api_grpc")

_CALLER_HEADERS = (
    "x-signals-project",
    "x-signals-agent",
    "x-signals-run-id",
    "x-signals-tx-id",
)
_PROJECT_MAX = 200
_AGENT_MAX = 200
_ID_MAX = 80


def invocation_metadata(context) -> dict[str, str]:
    found: dict[str, str] = {}
    for item in context.invocation_metadata() or []:
        found[str(item[0]).lower()] = str(item[1])
    return found


def project_problem(meta: dict[str, str]) -> str | None:
    """Missing or oversized caller metadata on a mutation. None when it is usable."""
    project = meta.get("x-signals-project", "").strip()
    if not project:
        return "x-signals-project is required"
    if len(project) > _PROJECT_MAX:
        return "x-signals-project exceeds 200 characters"
    if len(meta.get("x-signals-agent", "").strip()) > _AGENT_MAX:
        return "x-signals-agent exceeds 200 characters"
    if len(meta.get("x-signals-run-id", "").strip()) > _ID_MAX:
        return "x-signals-run-id exceeds 80 characters"
    if len(meta.get("x-signals-tx-id", "").strip()) > _ID_MAX:
        return "x-signals-tx-id exceeds 80 characters"
    return None


def require_project(context, service: str, rpc: str) -> None:
    """Stop a mutation that has no usable project before any HTTP call."""
    started = time.monotonic()
    problem = project_problem(invocation_metadata(context))
    if problem is None:
        return
    _observe(service, rpc, grpc.StatusCode.INVALID_ARGUMENT, started)
    context.abort(grpc.StatusCode.INVALID_ARGUMENT, problem)


def caller_overlay(meta: dict[str, str]) -> dict[str, str]:
    overlay: dict[str, str] = {}
    for key in _CALLER_HEADERS:
        value = meta.get(key, "").strip()
        if value:
            overlay[key] = value
    return overlay


def http_timeout(context, cap: float) -> float:
    """Peer deadline wins, minus 5 s, and never above the route cap.

    A deadline under 6 s still gets a 1 s timeout so the call can fail
    with a status instead of a zero wait. A missing clock uses the cap.
    """
    remaining = getattr(context, "time_remaining", None)
    if not callable(remaining):
        return cap
    value = remaining()
    if value is None:
        return cap
    return max(1.0, min(value - 5.0, cap))


def with_query(path: str, params: list[tuple[str, str]]) -> str:
    if not params:
        return path
    return path + "?" + urlencode(params)


def as_struct(value: dict) -> Struct:
    struct = Struct()
    ParseDict(value, struct)
    return struct


def as_dict(body: Any) -> dict:
    return body if isinstance(body, dict) else {}


def call_http(
    api,
    context,
    *,
    service: str,
    rpc: str,
    method: str,
    path: str,
    payload: dict | None = None,
    cap: float,
) -> tuple[int, Any]:
    """One upstream call. 2xx returns ``(status, body)``. Other failures abort."""
    meta = invocation_metadata(context)
    project = meta.get("x-signals-project", "").strip()
    agent = meta.get("x-signals-agent", "").strip()
    if project or agent:
        log.info(
            "lattice caller project=%s agent=%s rpc=%s/%s",
            project,
            agent,
            service,
            rpc,
        )
    started = time.monotonic()
    timeout = http_timeout(context, cap)
    try:
        # {} still suppresses SEMANTICA_CALLER_*. None would read that env.
        status, body = _with_retry(
            api, method, path, payload, timeout, caller_overlay(meta)
        )
    except Exception as exc:
        mapped = map_upstream(exc)
        _observe(service, rpc, mapped.code, started)
        context.abort(mapped.code, mapped.message)
        raise RuntimeError(mapped.message) from exc
    _observe(service, rpc, grpc.StatusCode.OK, started)
    return status, body


def _with_retry(
    api,
    method: str,
    path: str,
    payload: dict | None,
    timeout: float,
    caller_headers: dict[str, str],
):
    try:
        return api.call(method, path, payload, timeout, caller_headers)
    except Exception as exc:
        if not may_retry(method, exc):
            raise
        return api.call(method, path, payload, timeout, caller_headers)


def _observe(service: str, rpc: str, code: grpc.StatusCode, started: float) -> None:
    requests_total.inc(service=service, method=rpc, code=code.name)
    latency_ms.observe((time.monotonic() - started) * 1000.0)
    if code == grpc.StatusCode.UNAVAILABLE:
        upstream_unavailable_total.inc()
    elif code == grpc.StatusCode.UNAUTHENTICATED:
        unauthenticated_total.inc()
    elif code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        resource_exhausted_total.inc(method=rpc)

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
    body: bytes | None = None,
    content_type: str | None = None,
    timeout: float | None = None,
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
        if content_type:
            headers["Content-Type"] = content_type
        # An explicit wait (the SHACL peer deadline) is not shortened or capped.
        wait = http_timeout(context, cap) if timeout is None else timeout

        def attempt():
            extra = {}
            if body is not None:
                extra["body"] = body
            return api.call(
                method,
                path,
                payload,
                timeout=wait,
                headers=headers,
                **extra,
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
