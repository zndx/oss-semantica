"""The lattice client sends the current API key, never the previous one."""

from __future__ import annotations

import urllib.request

from semantica.signals.api import SemanticaApi, _headers


class _Body:
    def __init__(self, payload: bytes, status: int = 200) -> None:
        self._payload = payload
        self.status = status

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> "_Body":
        return self

    def __exit__(self, *args: object) -> bool:
        return False


def test_headers_send_current_api_key(monkeypatch):
    monkeypatch.setenv("SEMANTICA_API_KEY", "lab-key")
    monkeypatch.setenv("SEMANTICA_API_KEY_PREVIOUS", "old-key")

    headers = _headers()

    assert headers["X-API-Key"] == "lab-key"
    assert "old-key" not in headers.values()


def test_headers_omit_api_key_when_unset(monkeypatch):
    monkeypatch.delenv("SEMANTICA_API_KEY", raising=False)

    assert "X-API-Key" not in _headers()


def test_headers_reread_the_environment(monkeypatch):
    monkeypatch.setenv("SEMANTICA_API_KEY", "first-key")
    assert _headers()["X-API-Key"] == "first-key"
    monkeypatch.setenv("SEMANTICA_API_KEY", "second-key")
    assert _headers()["X-API-Key"] == "second-key"


def test_call_sends_api_key_and_returns_the_body(monkeypatch):
    monkeypatch.setenv("SEMANTICA_API_KEY", "lab-key")
    seen: dict[str, str | None] = {}

    def _urlopen(request: urllib.request.Request, timeout: float) -> _Body:
        seen["header"] = request.get_header("X-api-key")
        seen["timeout"] = str(timeout)
        return _Body(b'{"ok": true}')

    monkeypatch.setattr(urllib.request, "urlopen", _urlopen)

    status, result = SemanticaApi("http://127.0.0.1:9", timeout=3).call(
        "GET", "/health"
    )

    assert status == 200
    assert result == {"ok": True}
    assert seen["header"] == "lab-key"
