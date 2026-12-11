"""Decisions servicer: caller metadata, Link 404, and precedent similarity."""

from __future__ import annotations

import json
import urllib.error
import urllib.request

import pytest

pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from semantica.signals.api import SemanticaApi  # noqa: E402
from semantica.signals.api_grpc.registry import semantica_api  # noqa: E402
from semantica.signals.api_grpc.services.decisions import (  # noqa: E402
    build_native_service,
)
from semantica.signals.wire.zndx.semantica.v1 import decisions_pb2  # noqa: E402


class _Abort(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.code = code
        self.details = details


class _Context:
    def __init__(self, metadata=()):
        self._metadata = metadata

    def invocation_metadata(self):
        return self._metadata

    def abort(self, code, details):
        raise _Abort(code, details)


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


def _install(monkeypatch, responses: list) -> list[urllib.request.Request]:
    seen: list[urllib.request.Request] = []

    def urlopen(request, timeout=None):
        seen.append(request)
        item = responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    return seen


def _service():
    return build_native_service(SemanticaApi("http://127.0.0.1:9")).servicer


def _ok(payload) -> _Response:
    return _Response(200, json.dumps(payload).encode())


def _decision(**metadata) -> dict:
    return {
        "decision_id": metadata.pop("decision_id", "d1"),
        "category": "credit",
        "scenario": "loan review",
        "reasoning": "income meets the threshold",
        "outcome": "approved",
        "confidence": 0.91,
        "timestamp": "2020-01-01T00:00:00+00:00",
        "metadata": {"category": "credit", **metadata},
    }


def _record_request() -> decisions_pb2.RecordDecisionRequest:
    return decisions_pb2.RecordDecisionRequest(
        category="credit",
        scenario="loan review",
        reasoning="income meets the threshold",
        outcome="approved",
        confidence=0.91,
        policy_result=decisions_pb2.POLICY_RESULT_BLOCKED,
    )


def test_record_cannot_smuggle_a_caller_and_posts_the_metadata(monkeypatch):
    fields = decisions_pb2.RecordDecisionRequest.DESCRIPTOR.fields_by_name
    assert "caller_project" not in fields
    assert "caller_agent" not in fields
    assert "run_id" not in fields
    assert "tx_id" not in fields
    request = _record_request()
    with pytest.raises(AttributeError):
        request.caller_project = "smuggled"

    monkeypatch.setenv("SEMANTICA_CALLER_PROJECT", "from-env")
    monkeypatch.setenv("SEMANTICA_CALLER_AGENT", "env-agent")
    monkeypatch.setenv("SEMANTICA_CALLER_RUN_ID", "env-run")
    monkeypatch.setenv("SEMANTICA_CALLER_TX_ID", "env-tx")
    body = _decision(caller_project="hermes")
    seen = _install(monkeypatch, [_ok(body)])

    response = _service().Record(request, _Context((("x-signals-project", "hermes"),)))

    sent = json.loads(seen[0].data.decode())
    assert sent["caller_project"] == "hermes"
    assert "caller_agent" not in sent
    assert "run_id" not in sent
    assert "tx_id" not in sent
    assert sent["outcome"] == "approved"
    assert sent["policy_result"] == "blocked"
    assert "smuggled" not in json.dumps(sent)
    assert "from-env" not in json.dumps(sent)
    assert "env-agent" not in json.dumps(sent)
    assert "env-run" not in json.dumps(sent)
    assert "env-tx" not in json.dumps(sent)
    headers = {key.lower(): value for key, value in seen[0].header_items()}
    assert headers["x-signals-project"] == "hermes"
    assert "x-signals-agent" not in headers
    assert "x-signals-run-id" not in headers
    assert "x-signals-tx-id" not in headers
    assert seen[0].get_method() == "POST"
    assert response.caller_project == "hermes"
    assert response.outcome == "approved"


def test_record_rejects_non_finite_confidence_before_http(monkeypatch):
    seen = _install(monkeypatch, [_ok(_decision())])
    request = _record_request()
    request.confidence = float("nan")

    with pytest.raises(_Abort) as err:
        _service().Record(request, _Context((("x-signals-project", "hermes"),)))

    assert err.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert seen == []


def test_http_wait_is_the_cap_or_the_time_the_peer_has_left(monkeypatch):
    waits = []

    def urlopen(request, timeout=None):
        waits.append(timeout)
        if request.get_method() == "POST":
            return _ok(_decision())
        return _ok([])

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    service = _service()
    project = (("x-signals-project", "hermes"),)

    class _Deadline(_Context):
        def __init__(self, remaining, metadata=()):
            super().__init__(metadata)
            self._remaining = remaining

        def time_remaining(self):
            return self._remaining

    service.List(decisions_pb2.ListDecisionsRequest(), _Context())
    service.List(decisions_pb2.ListDecisionsRequest(), _Deadline(None))
    service.List(decisions_pb2.ListDecisionsRequest(), _Deadline(10.0))
    service.List(decisions_pb2.ListDecisionsRequest(), _Deadline(0.2))
    service.List(decisions_pb2.ListDecisionsRequest(), _Deadline(9.22e18))
    service.Record(_record_request(), _Context(project))
    service.Record(_record_request(), _Deadline(30.0, project))
    service.Record(_record_request(), _Deadline(0.05, project))

    assert waits == [10.0, 10.0, 10.0, 0.2, 10.0, 30.0, 30.0, 0.05]


def test_record_and_link_require_a_project_before_any_http_call(monkeypatch):
    seen = _install(monkeypatch, [_ok(_decision()), _ok({})])
    with pytest.raises(_Abort) as recorded:
        _service().Record(_record_request(), _Context())
    with pytest.raises(_Abort) as linked:
        _service().Link(
            decisions_pb2.LinkDecisionsRequest(source_id="a", target_id="b"),
            _Context(),
        )

    assert recorded.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert linked.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert seen == []


def test_link_404_stays_not_found_when_the_edge_already_exists(monkeypatch):
    detail = "Both endpoints must be decision nodes that are already stored."
    error = urllib.error.HTTPError(
        "http://127.0.0.1:9/api/decisions/link",
        404,
        "missing",
        {},
        _ErrorBody(json.dumps({"detail": detail}).encode()),
    )
    seen = _install(monkeypatch, [error])

    with pytest.raises(_Abort) as err:
        _service().Link(
            decisions_pb2.LinkDecisionsRequest(
                source_id="a", target_id="b", relationship="CAUSED"
            ),
            _Context((("x-signals-project", "hermes"),)),
        )

    assert err.value.code == grpc.StatusCode.NOT_FOUND
    assert err.value.details == detail
    assert len(seen) == 1


def test_record_is_not_retried_when_the_connection_is_refused(monkeypatch):
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    seen = _install(monkeypatch, [refused, _ok(_decision())])

    with pytest.raises(_Abort) as err:
        _service().Record(
            _record_request(), _Context((("x-signals-project", "hermes"),))
        )

    assert err.value.code == grpc.StatusCode.UNAVAILABLE
    assert len(seen) == 1


def test_search_precedents_lifts_similarity_out_of_decision_extra(monkeypatch):
    rows = [
        _decision(similarity=0.42, note="kept"),
        _decision(decision_id="d2"),
    ]
    seen = _install(monkeypatch, [_ok(rows)])

    response = _service().SearchPrecedents(
        decisions_pb2.SearchPrecedentsRequest(scenario="loan review"),
        _Context((("X-Signals-Project", "hermes"),)),
    )

    assert response.hits[0].similarity == pytest.approx(0.42)
    assert response.hits[0].similarity_present is True
    assert "similarity" not in response.hits[0].decision.extra
    assert response.hits[0].decision.extra["note"] == "kept"
    assert response.hits[1].similarity_present is False
    assert response.hits[1].similarity == 0.0
    assert seen[0].get_header("X-signals-project") == "hermes"
    assert "/api/decisions/precedents?" in seen[0].full_url
    assert "limit=5" in seen[0].full_url


def test_list_does_not_require_a_project(monkeypatch):
    seen = _install(monkeypatch, [_ok([])])

    response = _service().List(decisions_pb2.ListDecisionsRequest(), _Context())

    assert list(response.decisions) == []
    assert len(seen) == 1
    assert seen[0].get_method() == "GET"


def test_list_retries_one_refused_get(monkeypatch):
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    seen = _install(monkeypatch, [refused, _ok([])])

    response = _service().List(decisions_pb2.ListDecisionsRequest(), _Context())

    assert list(response.decisions) == []
    assert len(seen) == 2


def test_unreachable_pair_is_ok_and_a_link_uses_weakest_link(monkeypatch):
    unreachable = {
        "source_id": "a",
        "target_id": "b",
        "causal_path": [],
        "causal_hop_count": 0,
        "intermediate_decisions": [],
        "confidence_decay": 0.0,
        "weakest_link": None,
        "interpretation": "No causal path found between the two nodes.",
    }
    linked = {
        "source_id": "a",
        "target_id": "c",
        "causal_path": ["a", "c"],
        "causal_hop_count": 1,
        "intermediate_decisions": [],
        "confidence_decay": 0.5,
        "weakest_link": {"source": "a", "target": "c", "edge_weight": 0.25},
        "interpretation": "Direct cause with confidence 0.50.",
    }
    _install(monkeypatch, [_ok(unreachable), _ok(linked)])
    service = _service()

    missing = service.CausalDistance(
        decisions_pb2.CausalDistanceRequest(source="a", target="b"), _Context()
    )
    found = service.CausalDistance(
        decisions_pb2.CausalDistanceRequest(source="a", target="c"), _Context()
    )

    assert list(missing.causal_path) == []
    assert missing.HasField("weakest_link") is False
    assert "No causal path" in missing.interpretation
    assert found.HasField("weakest_link") is True
    assert found.weakest_link.DESCRIPTOR.name == "WeakestLink"
    assert found.weakest_link.source == "a"
    assert found.weakest_link.target == "c"
    assert found.weakest_link.edge_weight == pytest.approx(0.25)


def test_chain_uses_causal_step_messages(monkeypatch):
    body = {
        "decision_id": "d1",
        "direction": "downstream",
        "chain": [
            {
                "id": "p",
                "type": "credit",
                "content": "approved",
                "relationship": "CAUSED",
                "hop": 1,
                "scenario": "loan review",
                "reasoning": "income",
                "outcome": "approved",
                "confidence": 0.5,
                "decision_maker": "sam",
                "caller_project": "hermes",
                "run_id": "run-1",
                "tx_id": "tx-1",
            }
        ],
    }
    _install(monkeypatch, [_ok(body)])

    response = _service().Chain(
        decisions_pb2.ChainRequest(
            decision_id="d1",
            direction=decisions_pb2.CAUSAL_DIRECTION_DOWNSTREAM,
        ),
        _Context(),
    )

    step = response.chain[0]
    assert step.DESCRIPTOR.name == "CausalStep"
    assert step.relationship == "CAUSED"
    assert step.hop == 1
    assert step.caller_project == "hermes"
    assert response.direction == decisions_pb2.CAUSAL_DIRECTION_DOWNSTREAM


def test_get_explain_precedents_and_compliance_use_their_routes(monkeypatch):
    decision = _decision()
    explain = {
        "decision_id": "d1",
        "upstream": [],
        "downstream": [],
        "total_connections": 0,
    }
    compliance = {
        "decision_id": "d1",
        "compliant": False,
        "violations": [
            {"policy_id": "p1", "type": "violates", "metadata": {"rule": "cap"}}
        ],
    }
    seen = _install(
        monkeypatch,
        [_ok(decision), _ok(explain), _ok([decision]), _ok(compliance)],
    )
    service = _service()

    got = service.Get(decisions_pb2.GetDecisionRequest(decision_id="d1"), _Context())
    explained = service.Explain(
        decisions_pb2.ExplainRequest(decision_id="d1"), _Context()
    )
    found = service.Precedents(
        decisions_pb2.PrecedentsRequest(decision_id="d1"), _Context()
    )
    report = service.Compliance(
        decisions_pb2.ComplianceRequest(decision_id="d1"), _Context()
    )

    assert got.decision_id == "d1"
    assert explained.total_connections == 0
    assert len(found.decisions) == 1
    assert report.compliant is False
    assert report.violations[0].policy_id == "p1"
    assert report.violations[0].metadata["rule"] == "cap"
    urls = [item.full_url for item in seen]
    assert urls[0].endswith("/api/decisions/d1")
    assert urls[1].endswith("/api/decisions/d1/explain?max_depth=5")
    assert urls[2].endswith("/api/decisions/d1/precedents?limit=10")
    assert urls[3].endswith("/api/decisions/d1/compliance")


def test_build_native_service_registers_one_decisions_service():
    service = build_native_service(SemanticaApi("http://127.0.0.1:9"))
    full_name = decisions_pb2.DESCRIPTOR.services_by_name["Decisions"].full_name

    assert service.full_name == full_name
    assert full_name == "zndx.semantica.v1.Decisions"
    for name in (
        "List",
        "CausalDistance",
        "SearchPrecedents",
        "Get",
        "Chain",
        "Explain",
        "Record",
        "Link",
        "Precedents",
        "Compliance",
    ):
        assert callable(getattr(service.servicer, name))
    loaded = [item.full_name for item in semantica_api()]
    assert loaded.count(full_name) == 1
