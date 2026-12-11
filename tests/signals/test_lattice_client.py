"""SemanticaApi.call returns the status, and the SHACL deadline is the env plus 5 s."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

import pytest

from semantica.signals.api import HttpError, SemanticaApi, analytics_partial
from semantica.signals.api_grpc.limits import http_timeout, shacl_deadline
from semantica.signals.api_grpc.metrics import (
    LAB_ALERTS,
    decision_record_errors_total,
    firing_lab_alerts,
    reset_metrics,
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
    assert analytics_partial(got_status) is (status == 207)


def test_analytics_partial_is_only_the_207_check():
    assert analytics_partial(207) is True
    assert analytics_partial(200) is False
    assert analytics_partial(500) is False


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
    assert err.value.detail == detail


def test_convenience_method_returns_the_body(monkeypatch):
    _install(monkeypatch, [_Response(200, b'{"id":"n1"}')])

    assert SemanticaApi("http://127.0.0.1:9").get_node("n1") == {"id": "n1"}


def test_post_is_not_retried_when_the_connection_is_refused(monkeypatch):
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    seen = _install(monkeypatch, [refused, refused])

    with pytest.raises(urllib.error.URLError):
        SemanticaApi("http://127.0.0.1:9").call("POST", "/api/decisions", {"a": 1})

    assert len(seen) == 1


def test_get_retries_once_on_connection_refusal(monkeypatch):
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    seen = _install(monkeypatch, [refused, _Response(200, b'{"id":"n1"}')])

    status, body = SemanticaApi("http://127.0.0.1:9").call(
        "GET", "/api/graph/node?node_id=n1"
    )

    assert len(seen) == 2
    assert status == 200
    assert body == {"id": "n1"}


def test_shacl_deadline_is_the_env_value_plus_five_seconds(monkeypatch):
    monkeypatch.setenv("SEMANTICA_MAX_SHACL_TIMEOUT", "600")
    assert shacl_deadline() == 605.0
    monkeypatch.setenv("SEMANTICA_MAX_SHACL_TIMEOUT", "16")
    assert shacl_deadline() == 21.0
    monkeypatch.delenv("SEMANTICA_MAX_SHACL_TIMEOUT", raising=False)
    assert shacl_deadline() == 20.0
    assert shacl_deadline(12.0) == 12.0


def test_http_timeout_floors_at_one_second_and_keeps_the_route_cap():
    assert http_timeout(None, 600.0) == 600.0
    assert http_timeout(30.0, 600.0) == 25.0
    assert http_timeout(3.0, 600.0) == 1.0


def test_lab_alerts_follow_the_three_counters():
    reset_metrics()
    names = {alert.metric: alert for alert in LAB_ALERTS}
    assert names["semantica_lattice_api_upstream_unavailable_total"].for_seconds == 120
    assert (
        names["semantica_lattice_api_unauthenticated_total"].condition == "any increase"
    )
    assert (
        names["semantica_lattice_api_decision_record_errors_total"].condition
        == "step change"
    )

    assert firing_lab_alerts(0) == ()
    upstream_unavailable_total.inc()
    assert firing_lab_alerts(30) == ()
    assert firing_lab_alerts(150) == (
        "semantica_lattice_api_upstream_unavailable_total",
    )

    unauthenticated_total.inc()
    assert "semantica_lattice_api_unauthenticated_total" in firing_lab_alerts(151)
    decision_record_errors_total.inc()
    fired = firing_lab_alerts(152)
    assert "semantica_lattice_api_decision_record_errors_total" in fired
    assert (
        "semantica_lattice_api_decision_record_errors_total"
        not in firing_lab_alerts(153)
    )
    reset_metrics()
