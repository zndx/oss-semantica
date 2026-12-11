"""Graph servicer against a fake HTTP process."""

from __future__ import annotations

import json
import threading
import urllib.parse
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from semantica.signals.api import SemanticaApi  # noqa: E402
from semantica.signals.api_grpc.metrics import (  # noqa: E402
    reset_metrics,
    resource_exhausted_total,
    unauthenticated_total,
    upstream_unavailable_total,
)
from semantica.signals.api_grpc.registry import semantica_api  # noqa: E402
from semantica.signals.api_grpc.services import graph as graph_service  # noqa: E402
from semantica.signals.wire.zndx.semantica.v1 import graph_pb2  # noqa: E402

_VECTOR_KEYS = (
    "embedding",
    "embeddings",
    "vector",
    "node_embedding",
    "node2vec_embedding",
    "semantic_embedding",
    "reasoning_embedding",
)

_CALLER_ENV = (
    "SEMANTICA_CALLER_PROJECT",
    "SEMANTICA_CALLER_AGENT",
    "SEMANTICA_CALLER_RUN_ID",
    "SEMANTICA_CALLER_TX_ID",
)


class _Abort(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.code = code
        self.details = details


class _Context:
    def __init__(self, metadata=()):
        self._metadata = metadata
        self._code = None
        self._details = ""

    def invocation_metadata(self):
        return self._metadata

    def abort(self, code, details):
        self._code = code
        self._details = details
        raise _Abort(code, details)

    def code(self):
        return self._code

    def set_code(self, code):
        self._code = code

    def set_details(self, details):
        self._details = details


@pytest.fixture
def upstream(monkeypatch):
    for name in _CALLER_ENV:
        monkeypatch.delenv(name, raising=False)
    state = {"handler": lambda method, path, body, headers: (500, {"detail": "unset"})}
    seen = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return

        def _handle(self):
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            record = {
                "method": self.command,
                "path": self.path,
                "headers": {key.lower(): value for key, value in self.headers.items()},
                "body": raw,
            }
            seen.append(record)
            status, payload = state["handler"](
                self.command, self.path, raw, record["headers"]
            )
            data = (
                payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            )
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self._handle()

        def do_POST(self):
            self._handle()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    api = SemanticaApi(base=f"http://127.0.0.1:{server.server_address[1]}", timeout=5)
    try:
        yield type("Upstream", (), {"api": api, "requests": seen, "state": state})()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _servicer(upstream):
    return graph_service.build_native_service(upstream.api).servicer


def _query(path):
    return urllib.parse.parse_qs(urllib.parse.urlsplit(path).query)


def test_build_native_service_returns_one_graph_service():
    service = graph_service.build_native_service(SemanticaApi("http://127.0.0.1:9"))
    assert service.full_name == graph_pb2.DESCRIPTOR.services_by_name["Graph"].full_name
    assert not isinstance(service, (list, tuple))
    found = semantica_api()
    assert [item.full_name for item in found] == [service.full_name]


def test_get_node_404_is_not_found_without_a_project(upstream):
    upstream.state["handler"] = lambda method, path, body, headers: (
        404,
        {"detail": "Node 'missing' not found"},
    )
    context = _Context()
    with pytest.raises(_Abort) as err:
        _servicer(upstream).GetNode(
            graph_pb2.GetNodeRequest(node_id="missing"), context
        )
    assert err.value.code == grpc.StatusCode.NOT_FOUND
    assert "missing" in err.value.details
    assert len(upstream.requests) == 1
    assert "x-signals-project" not in upstream.requests[0]["headers"]
    assert "node_id=missing" in upstream.requests[0]["path"]


def test_distance_matrix_413_is_resource_exhausted(upstream):
    reset_metrics()
    upstream.state["handler"] = lambda method, path, body, headers: (
        413,
        {"detail": "Too many nodes: 51 requested; maximum is 50 per request."},
    )
    context = _Context()
    with pytest.raises(_Abort) as err:
        _servicer(upstream).DistanceMatrix(
            graph_pb2.DistanceMatrixRequest(node_ids=["a", "b"]), context
        )
    assert err.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert "Too many nodes" in err.value.details
    assert resource_exhausted_total.value(method="DistanceMatrix") == 1
    assert upstream.requests[0]["method"] == "POST"
    assert upstream.requests[0]["path"] == "/api/graph/distance-matrix"


def test_find_path_503_is_unavailable_but_not_an_upstream_outage(upstream):
    reset_metrics()
    upstream.state["handler"] = lambda method, path, body, headers: (
        503,
        {"detail": "PathFinder not available; KG extras may not be installed."},
    )
    context = _Context()
    with pytest.raises(_Abort) as err:
        _servicer(upstream).FindPath(
            graph_pb2.FindPathRequest(source="a", target="b"), context
        )
    assert err.value.code == grpc.StatusCode.UNAVAILABLE
    assert "PathFinder" in err.value.details
    assert upstream_unavailable_total.total() == 0
    assert unauthenticated_total.total() == 0


def test_bad_bbox_is_invalid_argument_before_http(upstream):
    context = _Context()
    request = graph_pb2.ListNodesRequest(
        bbox=graph_pb2.BoundingBox(min_x=0, min_y=5, max_x=1, max_y=4)
    )
    with pytest.raises(_Abort) as err:
        _servicer(upstream).ListNodes(request, context)
    assert err.value.code == grpc.StatusCode.INVALID_ARGUMENT
    assert upstream.requests == []


def test_get_neighbors_empty_list_is_ok(upstream):
    upstream.state["handler"] = lambda method, path, body, headers: (200, [])
    response = _servicer(upstream).GetNeighbors(
        graph_pb2.GetNeighborsRequest(node_id="gone", depth=2), _Context()
    )
    assert list(response.neighbors) == []
    assert upstream.requests[0]["path"].startswith("/api/graph/node/gone/neighbors")
    assert _query(upstream.requests[0]["path"])["depth"] == ["2"]


def test_distance_row_stays_directed(upstream):
    upstream.state["handler"] = lambda method, path, body, headers: (
        200,
        {
            "nodes": ["a", "b"],
            "metric": "hops",
            "matrix": [[0, 2.0], [None, 0]],
            "unreachable_pairs": [["b", "a"]],
            "computation_time_ms": 1.5,
        },
    )
    response = _servicer(upstream).DistanceMatrix(
        graph_pb2.DistanceMatrixRequest(
            node_ids=["a", "b"], metric=graph_pb2.DISTANCE_METRIC_HOPS
        ),
        _Context(),
    )
    assert list(response.nodes) == ["a", "b"]
    assert response.metric == graph_pb2.DISTANCE_METRIC_HOPS
    assert list(response.matrix[0].cells) == [0.0, 2.0]
    assert list(response.matrix[0].present) == [True, True]
    assert list(response.matrix[1].present) == [False, True]
    assert response.matrix[1].cells[0] == 0.0
    assert [(item.source, item.target) for item in response.unreachable_pairs] == [
        ("b", "a")
    ]
    sent = json.loads(upstream.requests[0]["body"])
    assert sent == {"node_ids": ["a", "b"], "metric": "hops"}


def test_search_sends_filters_and_moves_vectors(upstream):
    upstream.state["handler"] = lambda method, path, body, headers: (
        200,
        {
            "results": [
                {
                    "node": {
                        "id": "n1",
                        "type": "concept",
                        "content": "lims",
                        "properties": {
                            "embedding": [0.25, 0.5],
                            "note": "kept",
                        },
                    },
                    "score": 0.8,
                    "hop_distance": 0,
                    "semantic_similarity": 0.4,
                }
            ],
            "total": 1,
            "query": "lims",
        },
    )
    response = _servicer(upstream).SearchNodes(
        graph_pb2.SearchNodesRequest(
            query="lims",
            limit=20,
            node_type="concept",
            min_confidence=0.4,
            tags=["a", "b"],
            anchor_node="n1",
            max_hops=3,
            rank_by=graph_pb2.SEARCH_RANK_HYBRID,
        ),
        _Context(),
    )
    sent = json.loads(upstream.requests[0]["body"])
    assert sent["filters"] == {
        "type": "concept",
        "min_confidence": 0.4,
        "tags": ["a", "b"],
    }
    assert "min_semantic_similarity" not in sent
    assert "min_semantic_similarity" not in sent["filters"]
    assert sent["rank_by"] == "hybrid"
    assert sent["anchor_node"] == "n1"
    assert sent["max_hops"] == 3
    assert sent["limit"] == 20
    hit = response.results[0]
    assert hit.hop_distance == 0
    assert hit.semantic_similarity == pytest.approx(0.4)
    assert list(hit.node.vectors["embedding"].values) == pytest.approx([0.25, 0.5])
    assert "embedding" not in hit.node.properties
    assert hit.node.properties["note"] == "kept"


def test_list_nodes_packed_vectors_span_chunks_and_finish_ok(upstream):
    width = 100_000
    count = 30
    big = [1] * width
    small = [0.25, 0.5, 0.75]
    nodes = []
    for index in range(count):
        properties = {"label": f"n{index}", "embedding": big}
        if index == 0:
            for key in _VECTOR_KEYS:
                if key != "embedding":
                    properties[key] = list(small)
        nodes.append(
            {
                "id": f"n{index}",
                "type": "place",
                "content": "c",
                "properties": properties,
                "valid_from": "2020-01-01",
            }
        )
    upstream.state["handler"] = lambda method, path, body, headers: (
        200,
        {
            "nodes": nodes,
            "total": count,
            "skip": 2,
            "limit": 5000,
            "next_cursor": "next",
            "has_more": True,
        },
    )
    request = graph_pb2.ListNodesRequest(
        type="place",
        search="park",
        skip=2,
        limit=5000,
        cursor="cur-1",
        bbox=graph_pb2.BoundingBox(min_x=0, min_y=0, max_x=10, max_y=10),
    )
    context = _Context(
        [
            ("X-Signals-Project", "hermes"),
            ("x-signals-agent", "overwatch"),
            ("x-signals-run-id", "run-9"),
            ("x-signals-tx-id", "tx-9"),
        ]
    )
    stream = _servicer(upstream).ListNodes(request, context)
    assert isinstance(stream, Iterator)
    assert not isinstance(stream, list)
    chunks = list(stream)

    assert context.code() in (None, grpc.StatusCode.OK)
    assert len(upstream.requests) == 1
    query = _query(upstream.requests[0]["path"])
    assert query["type"] == ["place"]
    assert "node_type" not in query
    assert query["limit"] == ["5000"]
    assert query["skip"] == ["2"]
    assert query["search"] == ["park"]
    assert query["cursor"] == ["cur-1"]
    assert [float(part) for part in query["bbox"][0].split(",")] == [
        0.0,
        0.0,
        10.0,
        10.0,
    ]
    headers = upstream.requests[0]["headers"]
    assert headers["x-signals-project"] == "hermes"
    assert headers["x-signals-agent"] == "overwatch"
    assert headers["x-signals-run-id"] == "run-9"
    assert headers["x-signals-tx-id"] == "tx-9"

    sizes = [chunk.ByteSize() for chunk in chunks]
    assert len(chunks) > 1, sizes
    assert chunks[0].page_header is True
    assert chunks[0].total == count
    assert chunks[0].skip == 2
    assert chunks[0].limit == 5000
    assert chunks[0].next_cursor == "next"
    assert chunks[0].has_more is True
    assert chunks[0].nodes
    for later in chunks[1:]:
        assert later.page_header is False
        assert later.total == 0
        assert later.skip == 0
        assert later.limit == 0
        assert later.next_cursor == ""
        assert later.has_more is False
        assert later.nodes
    flat = [node for chunk in chunks for node in chunk.nodes]
    assert [node.id for node in flat] == [f"n{index}" for index in range(count)]
    for chunk in chunks:
        assert len(chunk.nodes) <= 100
        assert len(chunk.nodes) < count
        assert chunk.ByteSize() < 8 * 1024 * 1024
    first = flat[0]
    assert set(first.vectors) == set(_VECTOR_KEYS)
    for key in _VECTOR_KEYS:
        assert key not in first.properties
    assert first.properties["label"] == "n0"
    assert first.valid_from == "2020-01-01"
    assert len(first.vectors["embedding"].values) == width
    assert list(first.vectors["embedding"].values[:2]) == [1.0, 1.0]
    assert list(first.vectors["node2vec_embedding"].values) == pytest.approx(small)
    assert set(flat[1].vectors) == {"embedding"}
    assert "embedding" not in flat[1].properties


def test_a_node_over_the_frame_fails_that_stream(upstream, monkeypatch):
    reset_metrics()
    monkeypatch.setattr(graph_service, "_FRAME_BYTES", 1)
    upstream.state["handler"] = lambda method, path, body, headers: (
        200,
        {
            "nodes": [
                {"id": "small", "type": "t", "content": "a", "properties": {}},
                {"id": "big", "type": "t", "content": "x" * 40, "properties": {}},
            ],
            "total": 2,
            "skip": 0,
            "limit": 2,
            "next_cursor": None,
            "has_more": False,
        },
    )
    stream = _servicer(upstream).ListNodes(
        graph_pb2.ListNodesRequest(limit=2), _Context()
    )
    with pytest.raises(_Abort) as err:
        list(stream)
    assert err.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert len(upstream.requests) == 1
    assert resource_exhausted_total.value(method="ListNodes") == 1


def test_pending_chunk_is_yielded_before_an_oversized_node_fails(upstream, monkeypatch):
    reset_metrics()
    small = graph_service.node_from_json(
        {"id": "ok", "type": "t", "content": "a", "properties": {}}
    )
    big = graph_service.node_from_json(
        {"id": "fat", "type": "t", "content": "x" * 8000, "properties": {}}
    )
    header = {
        "total": 2,
        "skip": 0,
        "limit": 2,
        "next_cursor": "",
        "has_more": False,
    }
    packed = graph_service._pack_chunk([small], header)
    # Equality still fits. The next node alone is past this frame.
    assert big.ByteSize() > packed.ByteSize()
    monkeypatch.setattr(graph_service, "_FRAME_BYTES", packed.ByteSize())
    upstream.state["handler"] = lambda method, path, body, headers: (
        200,
        {
            "nodes": [
                {"id": "ok", "type": "t", "content": "a", "properties": {}},
                {"id": "fat", "type": "t", "content": "x" * 8000, "properties": {}},
            ],
            "total": 2,
            "skip": 0,
            "limit": 2,
            "next_cursor": None,
            "has_more": False,
        },
    )
    stream = _servicer(upstream).ListNodes(
        graph_pb2.ListNodesRequest(limit=2), _Context()
    )
    first = next(stream)
    assert first.page_header is True
    assert first.total == 2
    assert [node.id for node in first.nodes] == ["ok"]
    with pytest.raises(_Abort) as err:
        list(stream)
    assert err.value.code == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert err.value.details == "node exceeds the 64 MiB frame"
    assert resource_exhausted_total.value(method="ListNodes") == 1


def test_vector_keys_move_only_after_coercion(upstream):
    upstream.state["handler"] = lambda method, path, body, headers: (
        200,
        {
            "id": "n",
            "type": "t",
            "content": "c",
            "properties": {
                "embedding": ["0.5", "1"],
                "vector": ["not-a-number"],
            },
        },
    )
    node = _servicer(upstream).GetNode(
        graph_pb2.GetNodeRequest(node_id="n"), _Context()
    )
    assert list(node.vectors["embedding"].values) == pytest.approx([0.5, 1.0])
    assert "embedding" not in node.properties
    assert list(node.properties["vector"]) == ["not-a-number"]


def test_neighbor_hop_zero_stays_zero(upstream):
    upstream.state["handler"] = lambda method, path, body, headers: (
        200,
        [
            {
                "id": "b",
                "type": "t",
                "content": "c",
                "relationship": "rel",
                "weight": 1,
                "hop": 0,
            }
        ],
    )
    response = _servicer(upstream).GetNeighbors(
        graph_pb2.GetNeighborsRequest(node_id="a"), _Context()
    )
    assert response.neighbors[0].hop == 0


def test_remaining_reads_use_the_query_routes(upstream):
    def handler(method, path, body, headers):
        if path.startswith("/api/graph/edges"):
            return 200, {
                "edges": [
                    {
                        "id": "e1",
                        "familyId": "f1",
                        "source": "a",
                        "target": "b",
                        "type": "rel",
                        "weight": 2,
                    }
                ],
                "total": 1,
                "skip": 0,
                "limit": 100,
                "next_cursor": None,
                "has_more": False,
            }
        if path.startswith("/api/graph/path"):
            return 200, {
                "source": "a",
                "target": "b",
                "algorithm": "dijkstra",
                "path": ["a", "b"],
                "edge_ids": ["e1"],
                "total_weight": 2,
                "directed": False,
                "hop_count": 1,
                "distance_band": "direct",
                "semantic_similarity": 0.5,
                "interpretation": "short",
            }
        if path.startswith("/api/graph/semantic-neighborhood"):
            return 200, {
                "anchor_node": "a",
                "neighbors": [
                    {
                        "id": "b",
                        "type": "t",
                        "content": "c",
                        "similarity": 0.9,
                        "hop_distance": 1,
                    }
                ],
                "total": 1,
            }
        if path.startswith("/api/graph/stats"):
            return 200, {
                "node_count": 2,
                "edge_count": 1,
                "node_types": {"t": 2},
                "edge_types": {"rel": 1},
                "density": 0.5,
            }
        return 500, {"detail": f"unexpected {method} {path}"}

    upstream.state["handler"] = handler
    servicer = _servicer(upstream)
    edges = servicer.ListEdges(
        graph_pb2.ListEdgesRequest(type="rel", source="a", target="b", limit=100),
        _Context(),
    )
    assert edges.edges[0].family_id == "f1"
    assert edges.edges[0].weight == 2
    edge_query = _query(upstream.requests[-1]["path"])
    assert edge_query["type"] == ["rel"]
    assert "edge_type" not in edge_query

    path = servicer.FindPath(
        graph_pb2.FindPathRequest(
            source="a",
            target="b",
            algorithm=graph_pb2.PATH_ALGORITHM_DIJKSTRA,
            directed=False,
        ),
        _Context(),
    )
    path_query = _query(upstream.requests[-1]["path"])
    assert path_query["algorithm"] == ["dijkstra"]
    assert path_query["directed"] == ["false"]
    assert upstream.requests[-1]["path"].startswith("/api/graph/path?")
    assert path.algorithm == graph_pb2.PATH_ALGORITHM_DIJKSTRA
    assert path.directed is False
    assert path.semantic_similarity == pytest.approx(0.5)
    assert not path.HasField("bottleneck_node")

    neighborhood = servicer.SemanticNeighborhood(
        graph_pb2.SemanticNeighborhoodRequest(node_id="a", top_k=5, min_similarity=0.2),
        _Context(),
    )
    neighborhood_query = _query(upstream.requests[-1]["path"])
    assert neighborhood_query["node_id"] == ["a"]
    assert neighborhood_query["top_k"] == ["5"]
    assert neighborhood.neighbors[0].hop_distance == 1
    assert neighborhood.anchor_node == "a"

    stats = servicer.Stats(graph_pb2.StatsRequest(), _Context())
    assert stats.node_count == 2
    assert stats.edge_count == 1
    assert dict(stats.node_types) == {"t": 2}
    assert dict(stats.edge_types) == {"rel": 1}
    assert stats.density == pytest.approx(0.5)
    assert upstream.requests[-1]["path"] == "/api/graph/stats"


def test_watch_stays_unimplemented():
    context = _Context()
    with pytest.raises(NotImplementedError):
        graph_service.build_native_service(
            SemanticaApi("http://127.0.0.1:9")
        ).servicer.Watch(graph_pb2.WatchRequest(), context)
    assert context.code() == grpc.StatusCode.UNIMPLEMENTED
