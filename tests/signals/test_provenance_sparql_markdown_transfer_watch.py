"""Provenance, SPARQL, markdown, transfer, and Graph.Watch."""

from __future__ import annotations

import json
import queue
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator

import pytest

pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from google.protobuf import json_format  # noqa: E402

from semantica.signals.api import RawBody, SemanticaApi  # noqa: E402
from semantica.signals.api_grpc.limits import reset_heavy_slots  # noqa: E402
from semantica.signals.api_grpc.metrics import (  # noqa: E402
    reset_metrics,
    resource_exhausted_total,
    watch_subscribers,
)
from semantica.signals.api_grpc.policy import PolicyHook  # noqa: E402
from semantica.signals.api_grpc.registry import guard_servicer  # noqa: E402
from semantica.signals.api_grpc.services import graph as graph_mod  # noqa: E402
from semantica.signals.api_grpc.services import markdown as markdown_mod  # noqa: E402
from semantica.signals.api_grpc.services import provenance as provenance_mod
from semantica.signals.api_grpc.services import sparql as sparql_mod
from semantica.signals.api_grpc.services import transfer as transfer_mod
from semantica.signals.api_grpc.services import watch as watch_mod
from semantica.signals.wire.zndx.semantica.v1 import (  # noqa: E402
    graph_pb2,
    markdown_pb2,
    provenance_pb2,
    sparql_pb2,
    transfer_pb2,
    types_pb2,
)

_REVISION = "sha256:" + ("ab" * 32)


class Abort(Exception):
    def __init__(self, code, details, trailing=()):
        super().__init__(details)
        self.code = code
        self.details = details
        self.trailing = trailing


class Context:
    def __init__(self, metadata=(), remaining=None):
        self._metadata = metadata
        self._remaining = remaining
        self.trailing = ()
        self._callbacks = []
        self._active = True

    def invocation_metadata(self):
        return self._metadata

    def time_remaining(self):
        return self._remaining

    def abort(self, code, details):
        raise Abort(code, details, self.trailing)

    def set_trailing_metadata(self, metadata):
        self.trailing = tuple(metadata)

    def abort_with_status(self, status):
        self.trailing = tuple(getattr(status, "trailing_metadata", ()) or ())
        self.abort(status.code, status.details)

    def add_callback(self, callback):
        self._callbacks.append(callback)

    def cancel(self):
        self._active = False
        for callback in list(self._callbacks):
            callback()

    def is_active(self):
        return self._active


class _Response:
    def __init__(self, status, payload, headers=None):
        self.status = status
        self._payload = payload
        self.headers = headers or {}

    def read(self, amt=None):
        return self._payload

    def close(self):
        return None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


class FakeSocket:
    def __init__(self):
        self._queue = queue.Queue()
        self.closed = False

    def push(self, item):
        self._queue.put(item)

    def recv(self, timeout=None):
        if self.closed and self._queue.empty():
            raise watch_mod.GraphSocketError()
        try:
            item = self._queue.get(timeout=timeout)
        except queue.Empty:
            if self.closed:
                raise watch_mod.GraphSocketError()
            raise TimeoutError("idle")
        if isinstance(item, BaseException):
            raise item
        return item

    def close(self):
        self.closed = True
        self._queue.put(watch_mod.GraphSocketError())


def _install(monkeypatch, responses):
    seen = []
    pending = list(responses)

    def urlopen(request, timeout=None):
        seen.append((request, timeout))
        item = pending.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    return seen


def _request_headers(request):
    return {key.lower(): value for key, value in request.header_items()}


def _http_error(status, payload, url="http://127.0.0.1:9/x"):
    if isinstance(payload, (dict, list)):
        raw = json.dumps(payload).encode()
    elif isinstance(payload, bytes):
        raw = payload
    else:
        raw = str(payload).encode()
    return urllib.error.HTTPError(url, status, "error", {}, _Response(status, raw))


def _next(stream, timeout=2):
    holder = {}

    def run():
        try:
            holder["item"] = next(stream)
        except BaseException as exc:
            holder["error"] = exc

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(timeout)
    assert not thread.is_alive(), "timed out waiting for a watch event"
    if "error" in holder:
        raise holder["error"]
    return holder["item"]


def _wait_until(predicate, timeout=2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


@pytest.fixture
def sockets(monkeypatch):
    opened = []

    def connect(url, headers):
        sock = FakeSocket()
        opened.append((url, dict(headers), sock))
        return sock

    monkeypatch.setattr(watch_mod, "open_graph_socket", connect)
    return opened


def test_call_raw_returns_the_bytes_and_disposition(monkeypatch):
    _install(
        monkeypatch,
        [
            _Response(
                200,
                b"not-json",
                {
                    "Content-Type": "text/plain; charset=utf-8",
                    "Content-Disposition": 'attachment; filename="n_provenance.md"',
                },
            )
        ],
    )

    status, body = SemanticaApi("http://127.0.0.1:9").call(
        "GET", "/api/provenance/report?node_id=n&format=markdown", raw=True
    )

    assert status == 200
    assert isinstance(body, RawBody)
    assert body.body == b"not-json"
    assert body.media_type.startswith("text/plain")
    assert 'filename="n_provenance.md"' in body.content_disposition


def test_lineage_maps_optional_fields_and_quotes_the_node_id(monkeypatch):
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                json.dumps(
                    {
                        "nodes": [
                            {
                                "id": "n1",
                                "label": "Node",
                                "prov_type": "Entity",
                                "parent_id": "group_entity",
                                "source_document": "doc",
                                "source_location": "p1",
                                "source_quote": "quoted",
                                "confidence": 0.5,
                                "checksum": "abc",
                            },
                            {"id": "bare", "label": "Bare", "prov_type": "Agent"},
                        ],
                        "edges": [
                            {
                                "id": "e1",
                                "source": "n1",
                                "target": "bare",
                                "label": "wasDerivedFrom",
                                "direction": "upstream",
                            }
                        ],
                        "source": "audit",
                    }
                ).encode(),
            )
        ],
    )
    servicer = provenance_mod.build_native_service().servicer

    response = servicer.GetLineage(
        provenance_pb2.GetLineageRequest(node_id="node/1"), Context()
    )

    request, timeout = seen[0]
    assert request.get_method() == "GET"
    assert request.full_url.endswith("/api/provenance?node_id=node%2F1")
    assert timeout == 60.0
    assert len(response.nodes) == 2
    assert response.nodes[0].confidence == 0.5
    assert response.nodes[0].checksum == "abc"
    assert not response.nodes[1].HasField("confidence")
    assert not response.nodes[1].HasField("parent_id")
    assert response.edges[0].direction == "upstream"
    assert response.source == "audit"


def test_lineage_without_a_node_id_hits_the_collection(monkeypatch):
    seen = _install(monkeypatch, [_Response(200, b'{"nodes":[],"edges":[]}')])
    servicer = provenance_mod.build_native_service().servicer

    response = servicer.GetLineage(provenance_pb2.GetLineageRequest(), Context())

    assert seen[0][0].full_url.endswith("/api/provenance")
    assert list(response.nodes) == []
    assert not response.HasField("source")


def test_export_report_chunks_match_the_http_body(monkeypatch):
    body = b"y" * (1024 * 1024 + 3)
    _install(
        monkeypatch,
        [
            _Response(
                200,
                body,
                {
                    "Content-Type": "application/json",
                    "Content-Disposition": 'attachment; filename="node_1_provenance.json"',
                },
            )
        ],
    )
    servicer = provenance_mod.build_native_service().servicer

    chunks = list(
        servicer.ExportReport(
            provenance_pb2.ExportReportRequest(
                node_id="node 1", format=provenance_pb2.PROVENANCE_REPORT_JSON
            ),
            Context(),
        )
    )

    assert isinstance(chunks, list)
    assert chunks[0].media_type == "application/json"
    assert chunks[0].filename == "node_1_provenance.json"
    assert chunks[0].data == b""
    assert b"".join(chunk.data for chunk in chunks) == body
    assert len(chunks[1].data) == 1024 * 1024


def test_export_filenames_follow_the_route_disposition(monkeypatch):
    cases = [
        (
            transfer_pb2.EXPORT_FORMAT_TURTLE,
            "turtle",
            "semantica_export.ttl",
            "text/turtle",
        ),
        (
            transfer_pb2.EXPORT_FORMAT_NTRIPLES,
            "ntriples",
            "semantica_export.nt",
            "application/n-triples",
        ),
        (
            transfer_pb2.EXPORT_FORMAT_RDFXML,
            "rdfxml",
            "semantica_export.rdf",
            "application/rdf+xml",
        ),
        (
            transfer_pb2.EXPORT_FORMAT_JSONLD,
            "jsonld",
            "semantica_export.jsonld",
            "application/ld+json",
        ),
    ]
    servicer = transfer_mod.build_native_service().servicer
    for fmt, sent, filename, media in cases:
        seen = _install(
            monkeypatch,
            [
                _Response(
                    200,
                    b"rdf",
                    {
                        "Content-Type": media,
                        "Content-Disposition": f'attachment; filename="{filename}"',
                    },
                )
            ],
        )
        chunks = list(
            servicer.Export(transfer_pb2.ExportRequest(format=fmt), Context())
        )
        posted = json.loads(seen[0][0].data.decode())
        assert posted == {"format": sent}
        assert seen[0][1] == 120.0
        assert chunks[0].filename == filename
        assert chunks[0].media_type == media
        assert b"".join(chunk.data for chunk in chunks) == b"rdf"
        assert ".turtle" not in chunks[0].filename
        assert ".ntriples" not in chunks[0].filename
        assert ".rdfxml" not in chunks[0].filename


def test_export_is_an_iterator_and_holds_the_heavy_slot(monkeypatch):
    reset_heavy_slots()
    reset_metrics()
    _install(
        monkeypatch,
        [
            _Response(
                200,
                b"row",
                {
                    "Content-Type": "text/csv",
                    "Content-Disposition": 'attachment; filename="semantica_export.csv"',
                },
            )
        ]
        * 5,
    )
    native = transfer_mod.build_native_service()
    wrapped = guard_servicer(native.servicer, PolicyHook(), native.full_name)
    context = Context()
    try:
        streams = [
            wrapped.Export(transfer_pb2.ExportRequest(), context) for _ in range(4)
        ]
        assert all(isinstance(stream, Iterator) for stream in streams)
        with pytest.raises(Abort) as err:
            wrapped.Export(transfer_pb2.ExportRequest(), context)
        assert err.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert list(streams[0])[0].filename == "semantica_export.csv"
    finally:
        for stream in locals().get("streams", []):
            stream.close()
        reset_heavy_slots()
        reset_metrics()


def test_export_503_is_unavailable(monkeypatch):
    _install(monkeypatch, [_http_error(503, {"detail": "RDF export unavailable"})])
    servicer = transfer_mod.build_native_service().servicer

    with pytest.raises(Abort) as err:
        servicer.Export(
            transfer_pb2.ExportRequest(format=transfer_pb2.EXPORT_FORMAT_TURTLE),
            Context(),
        )

    assert err.value.code == grpc.StatusCode.UNAVAILABLE


def test_export_distances_rejects_empty_and_caps_at_200(monkeypatch):
    seen = _install(monkeypatch, [])
    servicer = transfer_mod.build_native_service().servicer

    with pytest.raises(Abort) as empty:
        servicer.ExportDistances(transfer_pb2.ExportDistancesRequest(), Context())
    assert empty.value.code == grpc.StatusCode.INVALID_ARGUMENT

    with pytest.raises(Abort) as huge:
        servicer.ExportDistances(
            transfer_pb2.ExportDistancesRequest(
                node_subset=[str(i) for i in range(201)]
            ),
            Context(),
        )
    assert huge.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert seen == []


def test_export_distances_defaults_include_and_is_not_heavy(monkeypatch):
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                b"a,b\n",
                {
                    "Content-Type": "text/csv",
                    "Content-Disposition": 'attachment; filename="distances.csv"',
                },
            )
        ]
        * 5,
    )
    servicer = transfer_mod.build_native_service().servicer
    request = transfer_pb2.ExportDistancesRequest(node_subset=["n1"])

    chunks = [list(servicer.ExportDistances(request, Context())) for _ in range(5)]

    posted = json.loads(seen[0][0].data.decode())
    assert posted["format"] == "csv"
    assert posted["include"] == [
        "source_id",
        "target_id",
        "hop_count",
        "distance_band",
    ]
    assert chunks[0][0].filename == "distances.csv"
    assert b"".join(chunk.data for chunk in chunks[0]) == b"a,b\n"


def test_sparql_error_body_stays_ok_without_a_project(monkeypatch):
    monkeypatch.setenv("SEMANTICA_CALLER_PROJECT", "from-env")
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                json.dumps(
                    {
                        "columns": [],
                        "rows": [],
                        "total": 0,
                        "truncated": False,
                        "error": "Only SELECT, ASK, CONSTRUCT, and DESCRIBE queries are permitted.",
                    }
                ).encode(),
            )
        ],
    )
    servicer = sparql_mod.build_native_service().servicer

    response = servicer.Execute(sparql_pb2.SparqlRequest(query="DROP ALL"), Context())

    request, timeout = seen[0]
    assert request.get_method() == "POST"
    assert request.full_url.endswith("/api/sparql")
    assert timeout == 30.0
    assert "x-signals-project" not in _request_headers(request)
    assert response.error.startswith("Only SELECT")
    assert list(response.columns) == []


def test_sparql_rows_and_a_peer_deadline(monkeypatch):
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                json.dumps(
                    {
                        "columns": ["result"],
                        "rows": [{"result": None}],
                        "total": 1,
                        "truncated": True,
                        "error_line": 4,
                        "error_column": 2,
                    }
                ).encode(),
            )
        ],
    )
    servicer = sparql_mod.build_native_service().servicer

    response = servicer.Execute(
        sparql_pb2.SparqlRequest(query="SELECT ?s WHERE { ?s ?p ?o }"),
        Context(
            metadata=[
                ("x-signals-project", "hermes"),
                ("x-signals-agent", "overwatch"),
            ],
            remaining=7.5,
        ),
    )

    request, timeout = seen[0]
    headers = _request_headers(request)
    assert headers["x-signals-project"] == "hermes"
    assert headers["x-signals-agent"] == "overwatch"
    assert timeout == 7.5
    assert json.loads(request.data.decode())["query"].startswith("SELECT")
    assert response.truncated is True
    assert response.error_line == 4
    assert response.error_column == 2
    assert json_format.MessageToDict(response.rows[0]) == {"result": None}


def test_no_deadline_sentinel_uses_the_route_default(monkeypatch):
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                json.dumps(
                    {"columns": [], "rows": [], "total": 0, "truncated": False}
                ).encode(),
            )
        ],
    )
    servicer = sparql_mod.build_native_service().servicer

    servicer.Execute(
        sparql_pb2.SparqlRequest(query="ASK {}"),
        Context(remaining=9e18),
    )

    _request, timeout = seen[0]
    assert timeout == 30.0


def test_sparql_is_not_retried_when_the_connection_is_refused(monkeypatch):
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    seen = _install(monkeypatch, [refused, refused])
    servicer = sparql_mod.build_native_service().servicer

    with pytest.raises(Abort) as err:
        servicer.Execute(
            sparql_pb2.SparqlRequest(query="SELECT ?s WHERE { ?s ?p ?o }"), Context()
        )

    assert err.value.code == grpc.StatusCode.UNAVAILABLE
    assert len(seen) == 1


def test_overlong_caller_is_invalid_and_skips_http(monkeypatch):
    seen = _install(monkeypatch, [])
    servicer = sparql_mod.build_native_service().servicer

    with pytest.raises(Abort) as err:
        servicer.Execute(
            sparql_pb2.SparqlRequest(query="ASK {}"),
            Context(metadata=[("x-signals-agent", "a" * 201)]),
        )

    assert err.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert seen == []


def test_markdown_read_nests_the_resource_and_leaves_changed_unset(monkeypatch):
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                json.dumps(
                    {
                        "resource": {"kind": "context-node", "id": "editable-node"},
                        "source": "---\nkind: context-node\n---\n",
                        "body": "hello",
                        "revision": _REVISION,
                        "editable": True,
                    }
                ).encode(),
            )
        ],
    )
    servicer = markdown_mod.build_native_service().servicer

    document = servicer.Read(
        markdown_pb2.ReadMarkdownRequest(
            kind=markdown_pb2.MARKDOWN_KIND_CONTEXT_NODE,
            resource_id="editable-node",
        ),
        Context(),
    )

    assert seen[0][0].full_url.endswith("/api/markdown/context-node/editable-node")
    assert "x-signals-project" not in _request_headers(seen[0][0])
    assert document.resource.kind == markdown_pb2.MARKDOWN_KIND_CONTEXT_NODE
    assert document.resource.id == "editable-node"
    assert document.revision == _REVISION
    assert document.editable is True
    assert not document.HasField("changed")


def test_markdown_404_is_not_found(monkeypatch):
    _install(monkeypatch, [_http_error(404, {"detail": "not found"})])
    servicer = markdown_mod.build_native_service().servicer

    with pytest.raises(Abort) as err:
        servicer.Read(
            markdown_pb2.ReadMarkdownRequest(
                kind=markdown_pb2.MARKDOWN_KIND_AGENT_MEMORY,
                resource_id="missing",
            ),
            Context(),
        )

    assert err.value.code == grpc.StatusCode.NOT_FOUND


def test_markdown_409_sets_the_revision_trailer(monkeypatch):
    detail = {
        "code": "revision_conflict",
        "message": "stale revision",
        "field": "expected_revision",
        "current_revision": _REVISION,
    }
    _install(monkeypatch, [_http_error(409, {"detail": detail})])
    servicer = markdown_mod.build_native_service().servicer
    context = Context(metadata=[("x-signals-project", "hermes")])

    with pytest.raises(Abort) as err:
        servicer.Apply(
            markdown_pb2.ApplyMarkdownRequest(
                kind=markdown_pb2.MARKDOWN_KIND_CONTEXT_NODE,
                resource_id="editable-node",
                markdown="updated",
                expected_revision=_REVISION,
            ),
            context,
        )

    assert err.value.code == grpc.StatusCode.ABORTED
    assert _REVISION in err.value.details
    assert context.trailing == (("x-semantica-revision", _REVISION),)


def test_markdown_apply_requires_a_project_and_a_revision(monkeypatch):
    seen = _install(monkeypatch, [])
    servicer = markdown_mod.build_native_service().servicer
    request = markdown_pb2.ApplyMarkdownRequest(
        kind=markdown_pb2.MARKDOWN_KIND_CONTEXT_NODE,
        resource_id="editable-node",
        markdown="updated",
        expected_revision=_REVISION,
    )

    with pytest.raises(Abort) as missing:
        servicer.Apply(request, Context())
    assert missing.value.code == grpc.StatusCode.INVALID_ARGUMENT

    with pytest.raises(Abort) as bad:
        servicer.Apply(
            markdown_pb2.ApplyMarkdownRequest(
                kind=markdown_pb2.MARKDOWN_KIND_CONTEXT_NODE,
                resource_id="editable-node",
                markdown="updated",
                expected_revision="sha256:nope",
            ),
            Context(metadata=[("x-signals-project", "hermes")]),
        )
    assert bad.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert seen == []


def test_markdown_apply_returns_the_nested_resource(monkeypatch):
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                json.dumps(
                    {
                        "resource": {"kind": "agent-memory", "id": "mem/1"},
                        "source": "body",
                        "body": "body",
                        "revision": _REVISION,
                        "editable": True,
                        "changed": True,
                    }
                ).encode(),
            )
        ],
    )
    servicer = markdown_mod.build_native_service().servicer

    document = servicer.Apply(
        markdown_pb2.ApplyMarkdownRequest(
            kind=markdown_pb2.MARKDOWN_KIND_AGENT_MEMORY,
            resource_id="mem/1",
            markdown="body",
            expected_revision=_REVISION,
        ),
        Context(metadata=[("x-signals-project", "hermes")], remaining=4),
    )

    request, timeout = seen[0]
    assert request.get_method() == "PUT"
    assert request.full_url.endswith("/api/markdown/agent-memory/mem/1")
    assert _request_headers(request)["x-signals-project"] == "hermes"
    assert timeout == 4
    assert json.loads(request.data.decode())["expected_revision"] == _REVISION
    assert document.resource.kind == markdown_pb2.MARKDOWN_KIND_AGENT_MEMORY
    assert document.resource.id == "mem/1"
    assert document.HasField("changed")
    assert document.changed is True


def test_import_requires_a_project_and_forwards_the_bytes(monkeypatch):
    servicer = transfer_mod.build_native_service().servicer
    message = transfer_pb2.TransferImportRequest(
        filename="graph.json", content=b'{"nodes":[]}'
    )

    def once():
        yield message

    missed = _install(monkeypatch, [])
    with pytest.raises(Abort) as missing:
        servicer.Import(once(), Context())
    assert missing.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert missed == []

    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                json.dumps(
                    {
                        "status": "success",
                        "message": "Import successful",
                        "nodes_added": 1,
                        "edges_added": 0,
                        "nodes_imported": 1,
                        "edges_imported": 0,
                    }
                ).encode(),
            )
        ],
    )
    response = servicer.Import(
        iter([message]),
        Context(metadata=[("x-signals-project", "hermes")]),
    )

    request, _timeout = seen[0]
    headers = _request_headers(request)
    assert request.get_method() == "POST"
    assert request.full_url.endswith("/api/import")
    assert headers["x-signals-project"] == "hermes"
    assert headers["content-type"].startswith("multipart/form-data")
    assert b'{"nodes":[]}' in request.data
    assert b'filename="graph.json"' in request.data
    assert response.nodes_added == 1
    assert response.nodes_imported == 1
    assert response.HasField("edges_imported")


def test_import_chunk_and_total_limits(monkeypatch):
    assert transfer_mod.CHUNK_BYTES == 1024 * 1024
    assert transfer_mod.IMPORT_MAX_BYTES == 50 * 1024 * 1024
    monkeypatch.setattr(transfer_mod, "CHUNK_BYTES", 8)
    monkeypatch.setattr(transfer_mod, "IMPORT_MAX_BYTES", 8)
    seen = _install(monkeypatch, [])
    servicer = transfer_mod.build_native_service().servicer
    context = Context(metadata=[("x-signals-project", "hermes")])

    with pytest.raises(Abort) as oversized:
        servicer.Import(
            iter(
                [
                    transfer_pb2.TransferImportRequest(
                        filename="graph.json", content=b"123456789"
                    ),
                ]
            ),
            context,
        )
    assert oversized.value.code == grpc.StatusCode.INVALID_ARGUMENT

    with pytest.raises(Abort) as total:
        servicer.Import(
            iter(
                [
                    transfer_pb2.TransferImportRequest(
                        filename="graph.csv", content=b"1234"
                    ),
                    transfer_pb2.TransferImportRequest(content=b"56789"),
                ]
            ),
            context,
        )
    assert total.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert seen == []


def test_watch_fans_out_then_resyncs_without_a_cursor(monkeypatch, sockets):
    monkeypatch.setenv("SEMANTICA_HTTP_URL", "http://127.0.0.1:8070")
    monkeypatch.setenv("SEMANTICA_API_KEY", "lab-key")
    monkeypatch.setenv("SEMANTICA_API_KEY_PREVIOUS", "old-key")
    servicer = graph_mod.build_native_service().servicer
    stream = servicer.Watch(graph_pb2.WatchRequest(), Context())
    try:
        assert _wait_until(lambda: len(sockets) >= 1)
        url, headers, sock = sockets[0]
        assert url == "ws://127.0.0.1:8070/ws/graph-updates"
        assert headers.get("X-API-Key") == "lab-key"
        assert "old-key" not in headers.values()
        assert "Origin" not in headers
        assert not any("cursor" in key.lower() for key in headers)
        sock.push(json.dumps({"event": "connection_ack", "data": {"connected": True}}))
        first = _next(stream)
        assert first.connected is True

        sock.push(
            json.dumps(
                {
                    "event": "graph_mutation",
                    "data": {
                        "event_type": "ADD_NODE",
                        "entity_id": "n1",
                        "payload": {
                            "id": "n1",
                            "type": "entity",
                            "properties": {
                                "content": "hello",
                                "kept": "yes",
                                "embedding": [0.25, 0.5],
                            },
                        },
                    },
                }
            )
        )
        added = _next(stream)
        assert added.event_type == graph_pb2.GRAPH_WATCH_EVENT_ADD_NODE
        assert added.WhichOneof("payload") == "node"
        assert added.node.id == "n1"
        assert added.node.content == "hello"
        assert list(added.node.vectors["embedding"].values) == [0.25, 0.5]
        props = json_format.MessageToDict(added.node.properties)
        assert "embedding" not in props
        assert props["kept"] == "yes"

        sock.push(
            json.dumps(
                {
                    "event": "graph_mutation",
                    "data": {
                        "event_type": "ADD_EDGE",
                        "entity_id": "e1",
                        "payload": {
                            "id": "e1",
                            "familyId": "f1",
                            "source_id": "n1",
                            "target_id": "n2",
                            "type": "related_to",
                            "weight": 2.5,
                        },
                    },
                }
            )
        )
        edge = _next(stream)
        assert edge.WhichOneof("payload") == "edge"
        assert edge.edge.source == "n1"
        assert edge.edge.target == "n2"
        assert edge.edge.family_id == "f1"
        assert edge.edge.weight == 2.5

        sock.push(
            json.dumps(
                {
                    "event": "graph_mutation",
                    "data": {
                        "event_type": "RELOAD_GRAPH",
                        "entity_id": "",
                        "payload": {"reason": "reset"},
                    },
                }
            )
        )
        reload = _next(stream)
        assert reload.event_type == graph_pb2.GRAPH_WATCH_EVENT_RELOAD_GRAPH
        assert reload.WhichOneof("payload") == "extra"
        assert json_format.MessageToDict(reload.extra) == {"reason": "reset"}

        sock.push(watch_mod.GraphSocketError())
        resync = _next(stream)
        assert resync.resync_required is True
        assert _wait_until(lambda: len(sockets) >= 2)
        assert sockets[1][0] == url
        assert not any("cursor" in key.lower() for key in sockets[1][1])
    finally:
        stream.close()


def test_watch_subscriber_cap_is_64(sockets):
    reset_metrics()
    servicer = graph_mod.build_native_service().servicer
    streams = []
    try:
        for _ in range(64):
            streams.append(servicer.Watch(graph_pb2.WatchRequest(), Context()))
        with pytest.raises(Abort) as err:
            servicer.Watch(graph_pb2.WatchRequest(), Context())
        assert err.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert resource_exhausted_total.value(method="Watch") == 1
        assert watch_subscribers.value() == 64
        assert _wait_until(lambda: len(sockets) == 1)
        sockets[0][2].push(
            json.dumps({"event": "connection_ack", "data": {"connected": True}})
        )
        assert _next(streams[0]).connected is True
        assert _next(streams[63]).connected is True
    finally:
        for stream in streams:
            stream.close()
        reset_metrics()


def test_watch_cancel_releases_the_subscriber_slot(sockets):
    reset_metrics()
    servicer = graph_mod.build_native_service().servicer
    context = Context()
    stream = servicer.Watch(graph_pb2.WatchRequest(), context)
    try:
        assert watch_subscribers.value() == 1
        context.cancel()
        assert watch_subscribers.value() == 0
        assert _wait_until(lambda: sockets and sockets[0][2].closed)
    finally:
        stream.close()
        reset_metrics()


def test_watch_keeps_a_bad_vector_and_uses_the_session_weight(sockets):
    servicer = graph_mod.build_native_service().servicer
    stream = servicer.Watch(graph_pb2.WatchRequest(), Context())
    try:
        assert _wait_until(lambda: len(sockets) >= 1)
        sock = sockets[0][2]
        sock.push(json.dumps({"event": "connection_ack", "data": {"connected": True}}))
        assert _next(stream).connected is True
        sock.push(
            json.dumps(
                {
                    "event": "graph_mutation",
                    "data": {
                        "event_type": "ADD_NODE",
                        "entity_id": "n1",
                        "payload": {
                            "id": "n1",
                            "type": "entity",
                            "properties": {"embedding": ["nope"], "kept": "yes"},
                        },
                    },
                }
            )
        )
        added = _next(stream)
        props = json_format.MessageToDict(added.node.properties)
        assert props["embedding"] == ["nope"]
        assert "embedding" not in added.node.vectors
        sock.push(
            json.dumps(
                {
                    "event": "graph_mutation",
                    "data": {
                        "event_type": "ADD_EDGE",
                        "entity_id": "e1",
                        "payload": {
                            "source_id": "n1",
                            "target_id": "n2",
                            "weight": "nope",
                        },
                    },
                }
            )
        )
        edge = _next(stream)
        assert edge.edge.weight == 1.0
    finally:
        stream.close()


def test_watch_handshake_403_is_unauthenticated(monkeypatch):
    pytest.importorskip("websockets")
    import importlib

    from websockets.datastructures import Headers
    from websockets.exceptions import InvalidStatus
    from websockets.http11 import Response

    opened = {"n": 0}

    def connect(*args, **kwargs):
        opened["n"] += 1
        raise InvalidStatus(Response(403, "Forbidden", Headers()))

    ws_client = importlib.import_module("websockets.sync.client")
    monkeypatch.setattr(ws_client, "connect", connect)
    reset_metrics()
    servicer = graph_mod.build_native_service().servicer
    stream = servicer.Watch(graph_pb2.WatchRequest(), Context())
    try:
        with pytest.raises(Abort) as err:
            _next(stream)
        assert err.value.code == grpc.StatusCode.UNAUTHENTICATED
        assert watch_subscribers.value() == 0
        time.sleep(0.2)
        assert opened["n"] == 1
    finally:
        stream.close()
        reset_metrics()


def test_watch_close_4401_is_unauthenticated(monkeypatch):
    def connect(url, headers):
        raise watch_mod.GraphSocketError(4401)

    monkeypatch.setattr(watch_mod, "open_graph_socket", connect)
    reset_metrics()
    servicer = graph_mod.build_native_service().servicer
    stream = servicer.Watch(graph_pb2.WatchRequest(), Context())
    try:
        with pytest.raises(Abort) as err:
            _next(stream)
        assert err.value.code == grpc.StatusCode.UNAUTHENTICATED
        assert watch_subscribers.value() == 0
    finally:
        stream.close()
        reset_metrics()


def test_watch_is_registered_once_on_the_graph_servicer():
    assert not hasattr(watch_mod, "build_native_service")
    service = graph_mod.build_native_service()
    assert service.full_name == graph_pb2.DESCRIPTOR.services_by_name["Graph"].full_name
    defined = type(service.servicer).__dict__
    assert "Watch" in defined
    assert "ListNodes" in defined
    assert "GetNode" in defined


def test_watch_heartbeat_uses_a_30_second_interval(monkeypatch, sockets):
    assert watch_mod.HEARTBEAT_SECONDS == 30
    monkeypatch.setattr(watch_mod, "HEARTBEAT_SECONDS", 0.05)
    servicer = graph_mod.build_native_service().servicer
    stream = servicer.Watch(graph_pb2.WatchRequest(), Context())
    try:
        assert _wait_until(lambda: len(sockets) >= 1)
        sockets[0][2].push(
            json.dumps({"event": "connection_ack", "data": {"connected": True}})
        )
        assert _next(stream).connected is True
        assert _next(stream).heartbeat is True
    finally:
        stream.close()


def test_empty_node_ids_mean_the_whole_graph(monkeypatch):
    seen = _install(
        monkeypatch,
        [
            _Response(
                200,
                b"{}",
                {
                    "Content-Type": "application/json",
                    "Content-Disposition": 'attachment; filename="semantica_export.json"',
                },
            )
        ],
    )
    servicer = transfer_mod.build_native_service().servicer
    context = Context(remaining=9)

    chunks = list(servicer.Export(transfer_pb2.ExportRequest(), context))

    assert json.loads(seen[0][0].data.decode()) == {"format": "json"}
    assert seen[0][1] == 9
    assert chunks[0].filename == "semantica_export.json"
    assert types_pb2.FileChunk is type(chunks[0])
