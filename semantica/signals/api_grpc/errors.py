"""Map an upstream failure onto a gRPC status. Family servicers call this."""

from __future__ import annotations

import errno
import json
import re
import socket
import urllib.error
import urllib.parse
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

import grpc

from semantica.signals.api import (
    HttpError,
    caller_limit_error,
    forwarded_caller,
    status_text,
)
from semantica.signals.api_grpc.metrics import (
    unauthenticated_total,
    upstream_unavailable_total,
)

# 200, 201, 204, and 207 are OK and do not come through here.
_HTTP_CODES = {
    400: grpc.StatusCode.INVALID_ARGUMENT,
    401: grpc.StatusCode.UNAUTHENTICATED,
    403: grpc.StatusCode.PERMISSION_DENIED,
    404: grpc.StatusCode.NOT_FOUND,
    409: grpc.StatusCode.ABORTED,
    413: grpc.StatusCode.RESOURCE_EXHAUSTED,
    422: grpc.StatusCode.INVALID_ARGUMENT,
    500: grpc.StatusCode.INTERNAL,
    501: grpc.StatusCode.UNIMPLEMENTED,
    502: grpc.StatusCode.UNAVAILABLE,
    503: grpc.StatusCode.UNAVAILABLE,
}

_WRITES = frozenset({"POST", "PATCH", "PUT", "DELETE"})


@dataclass(frozen=True)
class MappedStatus:
    code: grpc.StatusCode
    message: str
    http_status: int | None = None


def grpc_code(http_status: int) -> grpc.StatusCode:
    if 200 <= http_status < 300:
        return grpc.StatusCode.OK
    return _HTTP_CODES.get(http_status, grpc.StatusCode.UNKNOWN)


def _causes(exc: BaseException) -> list[BaseException]:
    found = [exc]
    if isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, BaseException):
        found.append(exc.reason)
    return found


def _is_refused(exc: BaseException) -> bool:
    for reason in _causes(exc):
        if isinstance(reason, ConnectionRefusedError):
            return True
        if isinstance(reason, OSError) and reason.errno == errno.ECONNREFUSED:
            return True
    return False


def _is_reset(exc: BaseException) -> bool:
    for reason in _causes(exc):
        if isinstance(reason, ConnectionResetError):
            return True
        if isinstance(reason, OSError) and reason.errno == errno.ECONNRESET:
            return True
    return False


def _is_timeout(exc: BaseException) -> bool:
    for reason in _causes(exc):
        if isinstance(reason, (TimeoutError, socket.timeout)):
            return True
    return False


def _cancelled(exc: BaseException) -> bool:
    code = getattr(exc, "code", None)
    if not callable(code):
        return False
    try:
        return code() == grpc.StatusCode.CANCELLED
    except Exception:
        return False


def map_upstream(exc: BaseException) -> MappedStatus:
    if isinstance(exc, HttpError):
        return MappedStatus(
            code=grpc_code(exc.http_status),
            message=status_text(exc.detail),
            http_status=exc.http_status,
        )
    if _cancelled(exc):
        return MappedStatus(grpc.StatusCode.CANCELLED, status_text(exc))
    if _is_timeout(exc):
        return MappedStatus(grpc.StatusCode.DEADLINE_EXCEEDED, status_text(exc))
    if _is_refused(exc) or _is_reset(exc):
        return MappedStatus(grpc.StatusCode.UNAVAILABLE, status_text(exc))
    return MappedStatus(grpc.StatusCode.UNKNOWN, status_text(exc))


def reject_caller(
    context, headers: dict[str, str], *, require_project: bool = False
) -> None:
    """Abort when a mutation has no project, or a caller header is too long."""
    if require_project and not headers.get("x-signals-project"):
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, "x-signals-project is required")
    name = caller_limit_error(headers)
    if name:
        context.abort(
            grpc.StatusCode.INVALID_ARGUMENT,
            f"{name} exceeds the maximum length",
        )


def _conflict_revision(detail: str) -> str:
    try:
        parsed = json.loads(detail)
    except json.JSONDecodeError:
        return ""
    if not isinstance(parsed, dict):
        return ""
    value = parsed.get("current_revision")
    nested = parsed.get("detail")
    if value is None and isinstance(nested, dict):
        value = nested.get("current_revision")
    return str(value) if value else ""


def _abort(context, code: grpc.StatusCode, message: str, metadata: tuple) -> None:
    if metadata:
        setter = getattr(context, "set_trailing_metadata", None)
        if callable(setter):
            setter(metadata)
        abort_with = getattr(context, "abort_with_status", None)
        if callable(abort_with):
            abort_with(
                SimpleNamespace(code=code, details=message, trailing_metadata=metadata)
            )
            return
    context.abort(code, message)


def abort_conflict(context, exc: HttpError) -> None:
    """409. The status text keeps ``current_revision`` and the trailer echoes it."""
    mapped = map_upstream(exc)
    revision = _conflict_revision(exc.detail)
    metadata = (("x-semantica-revision", revision),) if revision else ()
    message = mapped.message
    if revision and revision not in message:
        message = f"{message} {revision}"
    _abort(context, mapped.code, message, metadata)


def abort_upstream(context, exc: BaseException) -> None:
    mapped = map_upstream(exc)
    if mapped.code == grpc.StatusCode.UNAVAILABLE:
        upstream_unavailable_total.inc()
    elif mapped.code == grpc.StatusCode.UNAUTHENTICATED:
        unauthenticated_total.inc()
    _abort(context, mapped.code, mapped.message, ())


def upstream(
    context,
    api,
    method: str,
    path: str,
    payload: dict | None = None,
    *,
    headers: dict[str, str],
    timeout: float | None = None,
    data: bytes | None = None,
    content_type: str | None = None,
    raw: bool = False,
) -> tuple[int, Any]:
    """One HTTP call. ``call`` does not retry; this does not either."""
    with forwarded_caller(headers):
        try:
            return api.call(
                method,
                path,
                payload,
                timeout=timeout,
                data=data,
                content_type=content_type,
                raw=raw,
            )
        except HttpError as exc:
            if exc.http_status == 409:
                abort_conflict(context, exc)
            abort_upstream(context, exc)
        except Exception as exc:
            abort_upstream(context, exc)
    raise RuntimeError("upstream abort did not raise")


_FILENAME_STAR = re.compile(
    r"filename\*\s*=\s*(?:UTF-8''|utf-8'')([^;]+)", re.IGNORECASE
)
_FILENAME_QUOTED = re.compile(r'filename\s*=\s*"([^"]*)"', re.IGNORECASE)
_FILENAME_PLAIN = re.compile(r"filename\s*=\s*([^;]+)", re.IGNORECASE)


def content_disposition_filename(disposition: str) -> str:
    """Filename attribute from a Content-Disposition header, or empty."""
    text = disposition or ""
    starred = _FILENAME_STAR.search(text)
    if starred:
        return urllib.parse.unquote(starred.group(1).strip().strip('"'))
    quoted = _FILENAME_QUOTED.search(text)
    if quoted:
        return quoted.group(1)
    plain = _FILENAME_PLAIN.search(text)
    if plain:
        return plain.group(1).strip().strip('"')
    return ""


def media_type(value: str) -> str:
    return (value or "").split(";", 1)[0].strip()


def may_retry(method: str, exc: BaseException) -> bool:
    """One retry, and only a GET that failed before the status line.

    POST, PATCH, PUT, and DELETE are never retried. A timeout may mean the
    first call already committed.
    """
    if method.upper() in _WRITES or method.upper() != "GET":
        return False
    if isinstance(exc, HttpError):
        return False
    return _is_refused(exc)
