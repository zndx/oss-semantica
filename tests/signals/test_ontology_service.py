"""Ontology and Vocabulary unary servicers, including the alignment 500 fix."""

from __future__ import annotations

import json
import socket
import threading
import time
import urllib.error
import urllib.request

import pytest

pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from semantica.signals.api import HttpError, SemanticaApi  # noqa: E402
from semantica.signals.api_grpc.limits import reset_heavy_slots  # noqa: E402
from semantica.signals.api_grpc.policy import PolicyHook  # noqa: E402
from semantica.signals.api_grpc.registry import guard_servicer  # noqa: E402
from semantica.signals.api_grpc.services.ontology import (  # noqa: E402
    OntologyService,
    build_native_service,
)
from semantica.signals.api_grpc.services.vocabulary import (  # noqa: E402
    VocabularyService,
)
from semantica.signals.api_grpc.services.vocabulary import (  # noqa: E402
    build_native_service as build_vocabulary,
)
from semantica.signals.api_grpc.upstream import quote_iri  # noqa: E402
from semantica.signals.wire.zndx.semantica.v1 import (  # noqa: E402
    ontology_pb2,
    vocabulary_pb2,
)


class _Abort(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.grpc_code = code
        self.details = details


class _Context:
    def __init__(self, metadata=()):
        self._metadata = metadata

    def invocation_metadata(self):
        return self._metadata

    def abort(self, code, details):
        raise _Abort(code, details)


def _project(project="hermes"):
    return _Context([("x-signals-project", project), ("x-signals-agent", "overwatch")])


class _Api:
    def __init__(self, status=200, body=None, exc=None):
        self.status = status
        self.body = body
        self.exc = exc
        self.calls = []

    def call(self, method, path, payload=None, timeout=None, headers=None):
        self.calls.append(
            {
                "method": method,
                "path": path,
                "payload": payload,
                "timeout": timeout,
                "headers": headers,
            }
        )
        if self.exc is not None:
            raise self.exc
        return self.status, self.body


def test_each_module_returns_one_named_service():
    ontology = build_native_service(_Api(body=[]))
    vocabulary = build_vocabulary(_Api(body=[]))
    assert (
        ontology.full_name
        == ontology_pb2.DESCRIPTOR.services_by_name["Ontology"].full_name
    )
    assert (
        vocabulary.full_name
        == vocabulary_pb2.DESCRIPTOR.services_by_name["Vocabulary"].full_name
    )
    assert not isinstance(ontology, (list, tuple))
    assert not isinstance(vocabulary, (list, tuple))
    for name in (
        "Preview",
        "Load",
        "ValidateShacl",
        "GenerateShacl",
        "ListShaclShapes",
    ):
        assert name not in OntologyService.__dict__
    assert "GetGraph" in OntologyService.__dict__
    assert "Import" not in VocabularyService.__dict__
    assert "ListSchemes" in VocabularyService.__dict__


@pytest.mark.parametrize(
    "invoke",
    [
        lambda service, context: service.Create(
            ontology_pb2.CreateOntologyRequest(namespace="http://ex", name="N"),
            context,
        ),
        lambda service, context: service.Remove(
            ontology_pb2.RemoveOntologyRequest(ontology_uri="http://ex"), context
        ),
        lambda service, context: service.Toggle(
            ontology_pb2.ToggleOntologyRequest(ontology_uri="http://ex"), context
        ),
        lambda service, context: service.Refresh(
            ontology_pb2.RefreshOntologyRequest(ontology_uri="http://ex"), context
        ),
        lambda service, context: service.UpsertAlignment(
            ontology_pb2.UpsertAlignmentRequest(
                source_uri="http://a", target_uri="http://b"
            ),
            context,
        ),
        lambda service, context: service.DeleteAlignment(
            ontology_pb2.DeleteAlignmentRequest(id="row"), context
        ),
        lambda service, context: service.SaveDraft(
            ontology_pb2.SaveDraftRequest(ontology_uri="http://ex", author="qa"),
            context,
        ),
        lambda service, context: service.Propose(
            ontology_pb2.ProposeRequest(
                draft_id="d", ontology_uri="http://ex", summary="s"
            ),
            context,
        ),
        lambda service, context: service.Approve(
            ontology_pb2.ApproveProposalRequest(proposal_id="p"), context
        ),
        lambda service, context: service.Reject(
            ontology_pb2.RejectProposalRequest(proposal_id="p"), context
        ),
        lambda service, context: service.Publish(
            ontology_pb2.PublishProposalRequest(proposal_id="p"), context
        ),
        lambda service, context: service.Comment(
            ontology_pb2.CommentRequest(
                proposal_id="p", element_uri="http://ex#A", text="t", author="qa"
            ),
            context,
        ),
    ],
)
def test_mutations_require_a_project_and_do_not_call_http(invoke):
    api = _Api(body={})
    service = build_native_service(api).servicer
    with pytest.raises(_Abort) as err:
        invoke(service, _Context())
    assert err.value.grpc_code == grpc.StatusCode.INVALID_ARGUMENT
    assert api.calls == []


def test_suggest_and_vocabulary_reads_do_not_require_a_project():
    api = _Api(body=[])
    ontology = build_native_service(api).servicer
    ontology.SuggestAlignments(ontology_pb2.SuggestAlignmentsRequest(), _Context())
    ontology.GetEntityAlignments(
        ontology_pb2.GetEntityAlignmentsRequest(entity_uri="http://ex#A"),
        _Context(),
    )
    vocabulary = build_vocabulary(api).servicer
    vocabulary.ListSchemes(vocabulary_pb2.ListSchemesRequest(), _Context())
    assert len(api.calls) == 3
    assert all(
        call["headers"] == {} or call["headers"] is not None for call in api.calls
    )
    assert all(not (call["headers"] or {}) for call in api.calls)


def test_oversized_project_is_invalid_before_http():
    api = _Api(body=[])
    service = build_vocabulary(api).servicer
    context = _Context([("x-signals-project", "p" * 201)])
    with pytest.raises(_Abort) as err:
        service.ListSchemes(vocabulary_pb2.ListSchemesRequest(), context)
    assert err.value.grpc_code == grpc.StatusCode.INVALID_ARGUMENT
    assert api.calls == []


@pytest.mark.parametrize(
    ("status", "detail", "code"),
    [
        (501, "rdflib is not installed.", grpc.StatusCode.UNIMPLEMENTED),
        (
            502,
            "Could not fetch http://example.com/o.ttl: [Errno 111] Connection refused",
            grpc.StatusCode.UNAVAILABLE,
        ),
        (
            413,
            "Remote resource exceeds 67108864 bytes",
            grpc.StatusCode.RESOURCE_EXHAUSTED,
        ),
    ],
)
def test_refresh_maps_501_502_and_413(status, detail, code):
    api = _Api(exc=HttpError(status, detail))
    service = build_native_service(api).servicer
    with pytest.raises(_Abort) as err:
        service.Refresh(
            ontology_pb2.RefreshOntologyRequest(ontology_uri="http://example.com/o"),
            _project(),
        )
    assert err.value.grpc_code == code
    assert err.value.grpc_code != grpc.StatusCode.INTERNAL
    assert detail[:32] in err.value.details
    call = api.calls[0]
    assert call["method"] == "POST"
    assert call["path"].endswith("/refresh")
    assert call["payload"] is None
    assert "o.ttl" not in call["path"]
    assert call["headers"]["x-signals-project"] == "hermes"


def test_refresh_when_http_refuses_the_connection_is_not_internal():
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    api = _Api(exc=refused)
    service = build_native_service(api).servicer
    with pytest.raises(_Abort) as err:
        service.Refresh(
            ontology_pb2.RefreshOntologyRequest(ontology_uri="http://example.com/o"),
            _project(),
        )
    assert err.value.grpc_code == grpc.StatusCode.UNAVAILABLE
    assert err.value.grpc_code != grpc.StatusCode.INTERNAL


def test_upsert_sends_the_relation_literal_and_the_project_header(monkeypatch):
    monkeypatch.delenv("SEMANTICA_CALLER_PROJECT", raising=False)
    monkeypatch.delenv("SEMANTICA_CALLER_AGENT", raising=False)
    seen = []

    class _Response:
        status = 200

        def read(self):
            return json.dumps(
                {
                    "id": "row",
                    "source_uri": "http://a",
                    "source_label": "A",
                    "target_uri": "http://b",
                    "target_label": "B",
                    "relation": "owl:equivalentClass",
                    "predicate_uri": "http://www.w3.org/2002/07/owl#equivalentClass",
                    "confidence": 1,
                    "created_at": "t0",
                    "updated_at": "t1",
                }
            ).encode()

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    def urlopen(request, timeout=None):
        seen.append(request)
        return _Response()

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    service = build_native_service(SemanticaApi("http://127.0.0.1:9")).servicer
    response = service.UpsertAlignment(
        ontology_pb2.UpsertAlignmentRequest(
            source_uri="http://a",
            target_uri="http://b",
            relation=ontology_pb2.ALIGNMENT_RELATION_OWL_EQUIVALENT_CLASS,
        ),
        _project(),
    )
    assert response.relation == ontology_pb2.ALIGNMENT_RELATION_OWL_EQUIVALENT_CLASS
    body = json.loads(seen[0].data.decode())
    assert body["relation"] == "owl:equivalentClass"
    assert "confidence" not in body
    assert "caller_project" not in body
    headers = {key.lower(): value for key, value in seen[0].header_items()}
    assert headers["x-signals-project"] == "hermes"
    assert headers["x-signals-agent"] == "overwatch"


def test_get_graph_moves_embedding_keys_and_uses_the_heavy_slot():
    api = _Api(
        body={
            "uri": "http://example.org/onto",
            "nodes": [
                {
                    "id": "http://example.org/onto#Person",
                    "type": "owl:Class",
                    "content": "Person",
                    "entity_type": "class",
                    "properties": {
                        "rdfs:label": "Person",
                        "embedding": [0.25, 0.5],
                    },
                }
            ],
            "edges": [
                {
                    "id": "e1",
                    "familyId": "fam",
                    "source": "http://example.org/onto#Person",
                    "target": "http://example.org/onto#Agent",
                    "type": "rdfs:subClassOf",
                    "weight": 1,
                    "properties": {},
                }
            ],
        }
    )
    service = build_native_service(api)
    graph = service.servicer.GetGraph(
        ontology_pb2.GetOntologyGraphRequest(uri="http://example.org/onto"),
        _Context(),
    )
    assert graph.uri == "http://example.org/onto"
    assert graph.nodes[0].entity_type == "class"
    assert list(graph.nodes[0].node.vectors["embedding"].values) == [0.25, 0.5]
    assert "embedding" not in graph.nodes[0].node.properties
    assert graph.edges[0].family_id == "fam"

    reset_heavy_slots()
    release = threading.Event()
    entered = threading.Event()
    lock = threading.Lock()
    holders = {"n": 0}

    class _Blocking:
        def call(self, method, path, payload=None, timeout=None, headers=None):
            with lock:
                holders["n"] += 1
                if holders["n"] == 4:
                    entered.set()
            assert release.wait(timeout=2)
            return 200, {"uri": "u", "nodes": [], "edges": []}

    wrapped = guard_servicer(
        build_native_service(_Blocking()).servicer,
        PolicyHook(),
        service.full_name,
    )
    errors = []

    def run():
        try:
            wrapped.GetGraph(ontology_pb2.GetOntologyGraphRequest(uri="u"), _Context())
        except _Abort as exc:
            errors.append(exc.grpc_code)

    threads = [threading.Thread(target=run) for _ in range(4)]
    for thread in threads:
        thread.start()
    try:
        assert entered.wait(timeout=2)
        with pytest.raises(_Abort) as err:
            wrapped.GetGraph(ontology_pb2.GetOntologyGraphRequest(uri="u"), _Context())
        assert err.value.grpc_code == grpc.StatusCode.RESOURCE_EXHAUSTED
    finally:
        release.set()
        for thread in threads:
            thread.join(timeout=2)
        reset_heavy_slots()
    assert errors == []
    assert holders["n"] == 4


def test_vocabulary_hierarchy_nests_children():
    api = _Api(
        body=[
            {
                "uri": "http://ex/c",
                "pref_label": "C",
                "alt_labels": ["c2"],
                "children": [
                    {"uri": "http://ex/d", "pref_label": "D", "children": None}
                ],
            }
        ]
    )
    response = build_vocabulary(api).servicer.GetHierarchy(
        vocabulary_pb2.GetHierarchyRequest(scheme="http://ex/scheme"),
        _Context(),
    )
    assert response.nodes[0].pref_label == "C"
    assert list(response.nodes[0].alt_labels) == ["c2"]
    assert response.nodes[0].children[0].uri == "http://ex/d"
    assert response.nodes[0].children[0].children == []


def _bind() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def _serve(uvicorn, app):
    port = _bind()
    config = uvicorn.Config(
        app, host="127.0.0.1", port=port, log_level="warning", access_log=False
    )
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    deadline = time.time() + 8
    health = f"http://127.0.0.1:{port}/api/health"
    while time.time() < deadline:
        if server.started:
            try:
                urllib.request.urlopen(health, timeout=0.2).read()
                return server, port, thread
            except Exception:
                time.sleep(0.02)
        else:
            time.sleep(0.02)
    server.should_exit = True
    raise RuntimeError("ontology http server did not start")


def _stop(server, thread) -> None:
    server.should_exit = True
    thread.join(timeout=5)


def test_live_upsert_then_get_entity_alignments_is_not_internal(monkeypatch):
    pytest.importorskip("fastapi")
    uvicorn = pytest.importorskip("uvicorn")
    monkeypatch.setenv("SEMANTICA_ALLOW_ANONYMOUS", "true")
    from semantica.context.context_graph import ContextGraph
    from semantica.explorer.app import create_app
    from semantica.explorer.session import GraphSession

    app = create_app(session=GraphSession(ContextGraph(advanced_analytics=False)))
    server, port, thread = _serve(uvicorn, app)
    source = "http://example.org/onto-a#Person"
    target = "http://example.org/onto-b#PersonRecord"
    try:
        api = SemanticaApi(f"http://127.0.0.1:{port}", timeout=10)
        status, _created = api.call(
            "POST",
            "/api/ontology/alignments",
            {
                "source_uri": source,
                "target_uri": target,
                "relation": "owl:equivalentClass",
            },
        )
        assert status == 200
        got, rows = api.call("GET", "/api/ontology/alignments/" + quote_iri(source))
        assert got != 500
        assert got == 200
        assert {
            "source": source,
            "predicate": "owl:equivalentClass",
            "target": target,
        } in rows
        try:
            response = build_native_service(api).servicer.GetEntityAlignments(
                ontology_pb2.GetEntityAlignmentsRequest(entity_uri=source),
                _Context(),
            )
        except _Abort as exc:
            assert exc.grpc_code != grpc.StatusCode.INTERNAL
            raise
        matched = [
            item
            for item in response.alignments
            if item.source == source and item.target == target
        ]
        assert matched
        assert matched[0].predicate == "owl:equivalentClass"
    finally:
        _stop(server, thread)


def test_live_refresh_maps_501_502_413_and_a_refused_url(monkeypatch):
    pytest.importorskip("fastapi")
    uvicorn = pytest.importorskip("uvicorn")
    monkeypatch.setenv("SEMANTICA_ALLOW_ANONYMOUS", "true")
    from fastapi import HTTPException

    import semantica.explorer.routes.ontology as routes
    from semantica.explorer.app import create_app

    pending = {"code": 200, "detail": ""}

    def fetch(url):
        if pending["code"] == 501:
            return b"@prefix : <http://example.org/> ."
        raise HTTPException(status_code=pending["code"], detail=pending["detail"])

    def parse(content, fmt):
        raise HTTPException(status_code=pending["code"], detail=pending["detail"])

    monkeypatch.setattr(routes, "_fetch_url_sync", fetch)
    monkeypatch.setattr(routes, "_parse_rdf_sync", parse)
    app = create_app()
    server, port, thread = _serve(uvicorn, app)
    uri = "http://example.org/onto"
    try:
        app.state.ontology_registry = {
            uri: routes.OntologyEntry(
                uri=uri,
                name="Onto",
                format="turtle",
                source_url="http://example.com/onto.ttl",
            )
        }
        api = SemanticaApi(f"http://127.0.0.1:{port}", timeout=10)
        service = build_native_service(api).servicer
        cases = (
            (501, "rdflib is not installed.", grpc.StatusCode.UNIMPLEMENTED),
            (
                502,
                "Could not fetch http://example.com/onto.ttl: "
                "[Errno 111] Connection refused",
                grpc.StatusCode.UNAVAILABLE,
            ),
            (
                413,
                "Remote resource exceeds 67108864 bytes",
                grpc.StatusCode.RESOURCE_EXHAUSTED,
            ),
        )
        for status, detail, code in cases:
            pending["code"] = status
            pending["detail"] = detail
            with pytest.raises(_Abort) as err:
                service.Refresh(
                    ontology_pb2.RefreshOntologyRequest(ontology_uri=uri),
                    _project(),
                )
            assert err.value.grpc_code == code
            assert err.value.grpc_code != grpc.StatusCode.INTERNAL
            assert detail in err.value.details
    finally:
        _stop(server, thread)
