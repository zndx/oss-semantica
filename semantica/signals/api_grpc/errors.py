"""Map an upstream failure onto a gRPC status. Family servicers call this."""

from __future__ import annotations

import errno
import socket
import urllib.error
from dataclasses import dataclass

import grpc

from semantica.signals.api import HttpError, status_text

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
