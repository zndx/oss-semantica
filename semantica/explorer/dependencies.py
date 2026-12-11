"""
Semantica Explorer : FastAPI Dependencies

Provides ``Depends()``-compatible callables for injecting the
current ``GraphSession`` into route handlers, and for enforcing API-key
authentication on protected routes. WebSocket manager access is handled
directly via ``app.state.ws_manager``.
"""

import contextvars
import hmac
import os
import time
from typing import Dict, Optional

from fastapi import Request, HTTPException, Security, status
from fastapi.security.api_key import APIKeyHeader

from ..context.agent_memory import AgentMemory
from .markdown_resources import MarkdownResourceRegistry
from .session import GraphSession

_api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)
SESSION_COOKIE = "semantica_session"


class LoginSessions:
    """Process-local password sessions. A restart signs everyone out."""

    def __init__(self) -> None:
        self._tokens: dict[str, tuple[str, float]] = {}

    def put(self, token: str, username: str, expires_at: float) -> None:
        self._tokens[token] = (username, expires_at)

    def drop(self, token: str) -> None:
        self._tokens.pop(token, None)

    def username(self, token: Optional[str]) -> Optional[str]:
        if not token:
            return None
        row = self._tokens.get(token)
        if row is None:
            return None
        username, expires_at = row
        if expires_at <= time.time():
            self._tokens.pop(token, None)
            return None
        return username


def get_expected_api_key() -> Optional[str]:
    """Read the configured API key from the environment on every call.

    Read fresh (not cached) so tests and ops tooling can rotate the key
    without restarting the process.
    """
    return os.environ.get("SEMANTICA_API_KEY") or None


def anonymous_access_allowed() -> bool:
    return os.environ.get("SEMANTICA_ALLOW_ANONYMOUS", "").strip().lower() == "true"


def login_realm() -> str:
    return os.environ.get("SEMANTICA_LOGIN_REALM", "").strip()


def login_user() -> str:
    return (os.environ.get("SEMANTICA_LOGIN_USER") or "zndx").strip()


def spnego_keytab() -> str:
    return os.environ.get("SEMANTICA_SPNEGO_KEYTAB", "").strip()


def authentication_configured() -> bool:
    """True when an API key or a password-login realm is set."""
    return bool(get_expected_api_key()) or bool(login_realm())


def is_valid_api_key(candidate: Optional[str]) -> bool:
    """Return True if *candidate* matches the current or previous key.

    Anonymous access still opts in. ``SEMANTICA_API_KEY_PREVIOUS`` is the
    overlap window so HTTP can rotate before the engine. Both values are
    read on every call. An unset previous key leaves the current-key
    comparison unchanged, including a missing current key.
    """
    if anonymous_access_allowed():
        return True
    if not candidate:
        return False
    current = get_expected_api_key()
    previous = os.environ.get("SEMANTICA_API_KEY_PREVIOUS") or None
    if current and hmac.compare_digest(candidate, current):
        return True
    if previous and hmac.compare_digest(candidate, previous):
        return True
    return False


def session_username(request: Request) -> Optional[str]:
    sessions = getattr(request.app.state, "login_sessions", None)
    if sessions is None:
        return None
    return sessions.username(request.cookies.get(SESSION_COOKIE))


def _spnego_username(request: Request) -> Optional[str]:
    from .login import accept_spnego

    return accept_spnego(request.headers.get("authorization"))


def client_authenticated(request: Request, api_key: Optional[str] = None) -> bool:
    """True for anonymous opt-in, a matching API key, a login session, or SPNEGO."""
    if anonymous_access_allowed() or is_valid_api_key(api_key):
        return True
    if session_username(request):
        return True
    return _spnego_username(request) is not None


# Header name -> property key written by the mutation bridge.
_CALLER_HEADERS = {
    "x-signals-project": "caller_project",
    "x-signals-agent": "caller_agent",
    "x-signals-run-id": "run_id",
    "x-signals-tx-id": "tx_id",
}

caller_stamp: contextvars.ContextVar[Optional[Dict[str, str]]] = contextvars.ContextVar(
    "semantica_caller_stamp",
    default=None,
)


def current_caller_stamp() -> Dict[str, str]:
    """Caller keys captured for the request currently running, if any."""
    return caller_stamp.get() or {}


class CallerStampMiddleware:
    """Stash lattice caller headers for the mutation bridge.

    The bridge runs on the worker that writes the graph, not on the request
    task. Reads do not require these headers. An empty capture is set on
    every HTTP request so a missing header cannot inherit another task's stamp.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return
        found: Dict[str, str] = {}
        for raw_name, raw_value in scope.get("headers") or ():
            name = raw_name.decode("latin-1").lower()
            key = _CALLER_HEADERS.get(name)
            if key is None or key in found:
                continue
            value = raw_value.decode("latin-1").strip()
            if value:
                found[key] = value
        token = caller_stamp.set(found)
        try:
            await self.app(scope, receive, send)
        finally:
            caller_stamp.reset(token)


def require_auth(
    request: Request,
    api_key: Optional[str] = Security(_api_key_header),
) -> None:
    """Dependency enforcing auth on protected routes.

    An API key, a password-login session, or a SPNEGO token each suffice.
    SPNEGO is never required. With neither an API key nor ``SEMANTICA_LOGIN_REALM``,
    requests are refused with 503. ``SEMANTICA_ALLOW_ANONYMOUS=true`` opts into
    open access for local development.
    """
    if anonymous_access_allowed():
        return
    if not authentication_configured():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                "Server is not configured for authentication. Set the "
                "SEMANTICA_API_KEY environment variable, or explicitly opt "
                "into unauthenticated access (development only) with "
                "SEMANTICA_ALLOW_ANONYMOUS=true."
            ),
        )
    if is_valid_api_key(api_key) or session_username(request) or _spnego_username(request):
        return
    headers = {"WWW-Authenticate": "Negotiate"} if spnego_keytab() else None
    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=(
            "Sign in. The username is the Kerberos user principal "
            f"({login_user()})."
        ),
        headers=headers,
    )


def get_session(request: Request) -> GraphSession:
    """Retrieve the GraphSession stored on ``app.state``."""
    if not hasattr(request.app.state, "session") or request.app.state.session is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="GraphSession not initialized."
        )
    return request.app.state.session


def get_markdown_resources(request: Request) -> MarkdownResourceRegistry:
    """Retrieve the Markdown resource registry stored on ``app.state``."""
    resources = getattr(request.app.state, "markdown_resources", None)
    if resources is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Markdown resources are not initialized.",
        )
    return resources


def get_agent_memory(request: Request) -> AgentMemory:
    """Retrieve the optional AgentMemory configured for Explorer."""
    memory = getattr(request.app.state, "agent_memory", None)
    if memory is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="AgentMemory is not configured for this Explorer instance.",
        )
    return memory
