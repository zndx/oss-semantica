"""SemanticaApi.call returns the status, and the SHACL deadline is the env plus 5 s."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

import pytest

from semantica.signals.api import HttpError, SemanticaApi
from semantica.signals.api_grpc.limits import shacl_deadline
from semantica.signals.api_grpc.metrics import (
    LAB_ALERTS,
    decision_record_errors_total,
    unauthenticated_total,
    upstream_unavailable_total,
)


class _Response:
    def __init__(self, status: int, payload: bytes) -> None:
        self.status = status
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self) -> "_Response":
        return self

    def __exit__(self, *args: object) -> bool:
        return False


class _ErrorBody:
    def __init__(self, payload: bytes) -> None:
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def close(self) -> None:
        return None


def _install(
    monkeypatch, responses: list[_Response | Exception]
) -> list[urllib.request.Request]:
    seen: list[urllib.request.Request] = []

    def urlopen(request, timeout=None):
        seen.append(request)
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    return seen


@pytest.mark.parametrize(
    ("status", "payload", "body"),
    [
        (201, b'{"id":"created"}', {"id": "created"}),
        (204, b"", None),
        (207, b'{"centrality":{}}', {"centrality": {}}),
    ],
)
def test_call_returns_status_and_body_for_success(monkeypatch, status, payload, body):
    _install(monkeypatch, [_Response(status, payload)])

    got_status, got_body = SemanticaApi("http://127.0.0.1:9").call(
        "GET", "/api/analytics"
    )

    assert got_status == status
    assert got_body == body


def test_call_raises_http_error_without_parsing_the_code_from_text(monkeypatch):
    monkeypatch.setenv("SEMANTICA_API_KEY", "super-secret")
    body = _ErrorBody(b'{"detail":"rdflib is not installed."}')
    error = urllib.error.HTTPError("http://127.0.0.1:9/x", 501, "nope", {}, body)
    _install(monkeypatch, [error])

    with pytest.raises(HttpError) as err:
        SemanticaApi("http://127.0.0.1:9").call("POST", "/api/ontology/load", {})

    assert err.value.http_status == 501
    assert err.value.detail == "rdflib is not installed."
    assert not isinstance(err.value, RuntimeError)
    assert "501" not in str(err.value)
    assert "super-secret" not in str(err.value)


def test_validation_detail_list_is_kept_on_the_error(monkeypatch):
    detail = [{"loc": ["body", "name"], "msg": "field required", "type": "missing"}]
    body = _ErrorBody(json.dumps({"detail": detail}).encode())
    error = urllib.error.HTTPError("http://127.0.0.1:9/x", 422, "invalid", {}, body)
    _install(monkeypatch, [error])

    with pytest.raises(HttpError) as err:
        SemanticaApi("http://127.0.0.1:9").call("POST", "/api/ontology", {})

    assert err.value.http_status == 422
    assert err.value.detail == json.dumps(detail, separators=(",", ":"))


def test_error_body_is_parsed_before_the_detail_is_capped(monkeypatch):
    detail = "é" * 5000
    raw = json.dumps({"detail": detail, "pad": "é" * 5000}).encode()
    assert len(raw) > 8192
    body = _ErrorBody(raw)
    error = urllib.error.HTTPError("http://127.0.0.1:9/x", 400, "invalid", {}, body)
    _install(monkeypatch, [error])

    with pytest.raises(HttpError) as err:
        SemanticaApi("http://127.0.0.1:9").call("POST", "/api/ontology", {})

    stored = err.value.detail.encode("utf-8")
    assert stored == detail.encode("utf-8")[:1024]
    assert len(stored) == 1024
    assert err.value.detail.startswith("é")


def test_convenience_method_returns_the_body(monkeypatch):
    _install(monkeypatch, [_Response(200, b'{"id":"n1"}')])

    assert SemanticaApi("http://127.0.0.1:9").get_node("n1") == {"id": "n1"}


def test_post_is_not_retried_when_the_connection_is_refused(monkeypatch):
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    seen = _install(monkeypatch, [refused, refused])

    with pytest.raises(urllib.error.URLError):
        SemanticaApi("http://127.0.0.1:9").call("POST", "/api/decisions", {"a": 1})

    assert len(seen) == 1


def test_call_does_not_retry_a_refused_get(monkeypatch):
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    seen = _install(monkeypatch, [refused, _Response(200, b'{"id":"n1"}')])

    with pytest.raises(urllib.error.URLError):
        SemanticaApi("http://127.0.0.1:9").call("GET", "/api/graph/node?node_id=n1")

    assert len(seen) == 1


def test_shacl_deadline_is_the_env_value_plus_five_seconds(monkeypatch):
    monkeypatch.setenv("SEMANTICA_MAX_SHACL_TIMEOUT", "600")
    assert shacl_deadline() == 605.0
    monkeypatch.setenv("SEMANTICA_MAX_SHACL_TIMEOUT", "16")
    assert shacl_deadline() == 21.0
    monkeypatch.delenv("SEMANTICA_MAX_SHACL_TIMEOUT", raising=False)
    assert shacl_deadline() == 20.0
    assert shacl_deadline(12.0) == 12.0


def test_lab_alerts_are_three_rows_next_to_the_counters():
    assert LAB_ALERTS == (
        (upstream_unavailable_total.name, "non-zero for 120s"),
        (unauthenticated_total.name, "any increase"),
        (decision_record_errors_total.name, "step change"),
    )
