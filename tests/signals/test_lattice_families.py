"""Five lattice families over a fake HTTP server."""

from __future__ import annotations

import asyncio
import json
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from semantica.explorer.routes.enrich import run_reasoning  # noqa: E402
from semantica.explorer.routes.temporal import (  # noqa: E402
    _parse_query_dt,
    temporal_patterns,
)
from semantica.explorer.schemas import ReasoningRequest  # noqa: E402
from semantica.signals.api import SemanticaApi  # noqa: E402
from semantica.signals.api_grpc.limits import reset_heavy_slots  # noqa: E402
from semantica.signals.api_grpc.registry import semantica_api  # noqa: E402
from semantica.signals.api_grpc.services import (  # noqa: E402
    analytics,
    annotations,
    enrichment,
    memories,
    temporal,
)
from semantica.signals.wire.zndx.semantica.v1 import (  # noqa: E402
    analytics_pb2,
    analytics_pb2_grpc,
    annotations_pb2,
    annotations_pb2_grpc,
    enrichment_pb2,
    enrichment_pb2_grpc,
    memories_pb2,
    memories_pb2_grpc,
    temporal_pb2,
    temporal_pb2_grpc,
)

_PROJECT = (("x-signals-project", "hermes"),)


@dataclass
class Hit:
    method: str
    path: str
    query: dict
    body: object
    headers: dict
    status: int | None = None


@dataclass
class App:
    handlers: dict = field(default_factory=dict)
    calls: list = field(default_factory=list)
    release: threading.Event = field(default_factory=threading.Event)
    _entered: int = 0
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def __post_init__(self) -> None:
        self.release.set()

    def bump(self) -> None:
        with self._lock:
            self._entered += 1

    def entered(self) -> int:
        with self._lock:
            return self._entered

    def reset_traffic(self) -> None:
        with self._lock:
            self.calls.clear()
            self._entered = 0

    def dispatch(self, hit: Hit):
        with self._lock:
            self.calls.append(hit)
        handler = self.handlers.get((hit.method, hit.path))
        if handler is None:
            return 404, {"detail": f"no fixture for {hit.method} {hit.path}"}
        status, payload = handler(hit)
        hit.status = status
        return status, payload


def _handler_for(app: App):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return None

        def do_GET(self):
            self._go()

        def do_POST(self):
            self._go()

        def do_DELETE(self):
            self._go()

        def _go(self):
            parsed = urlsplit(self.path)
            query = {
                key: values[0]
                for key, values in parse_qs(
                    parsed.query, keep_blank_values=True
                ).items()
            }
            raw_len = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(raw_len) if raw_len else b""
            body = json.loads(raw.decode()) if raw else None
            headers = {key.lower(): value for key, value in self.headers.items()}
            hit = Hit(self.command, parsed.path, query, body, headers)
            try:
                status, payload = app.dispatch(hit)
            except Exception as exc:
                status, payload = 500, {"detail": f"{type(exc).__name__}: {exc}"}
            encoded = b"" if payload is None else json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Connection", "close")
            self.end_headers()
            if encoded:
                self.wfile.write(encoded)

    return Handler


@pytest.fixture
def lattice():
    app = App()
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), _handler_for(app))
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    host, port = httpd.server_address
    api = SemanticaApi(base=f"http://{host}:{port}", timeout=5)
    services = [
        temporal.build_native_service(api),
        analytics.build_native_service(api),
        enrichment.build_native_service(api),
        annotations.build_native_service(api),
        memories.build_native_service(api),
    ]
    server = grpc.server(futures_server())
    for service in services:
        service.add_to_server(service.servicer, server)
    grpc_port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    channel = grpc.insecure_channel(f"127.0.0.1:{grpc_port}")
    box = SimpleNamespace(
        app=app,
        base=f"http://{host}:{port}",
        temporal=temporal_pb2_grpc.TemporalStub(channel),
        analytics=analytics_pb2_grpc.AnalyticsStub(channel),
        enrichment=enrichment_pb2_grpc.EnrichmentStub(channel),
        annotations=annotations_pb2_grpc.AnnotationsStub(channel),
        memories=memories_pb2_grpc.MemoriesStub(channel),
    )
    try:
        yield box
    finally:
        channel.close()
        server.stop(0)
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=2)


def futures_server():
    from concurrent.futures import ThreadPoolExecutor

    return ThreadPoolExecutor(max_workers=8)


def test_registrar_loads_one_service_per_module():
    found = semantica_api()
    names = [item.full_name for item in found]
    expected = {
        "zndx.semantica.v1.Temporal",
        "zndx.semantica.v1.Analytics",
        "zndx.semantica.v1.Enrichment",
        "zndx.semantica.v1.Annotations",
        "zndx.semantica.v1.Memories",
    }
    # Later stack branches land more services in this same package.
    assert expected <= set(names)
    for name in expected:
        assert names.count(name) == 1


def test_bad_snapshot_timestamp_is_forwarded_and_stays_now(lattice):
    def snapshot(hit):
        at = hit.query.get("at")
        when = (
            _parse_query_dt(at)
            if at
            else datetime.now(timezone.utc).replace(tzinfo=None)
        )
        return 200, {
            "timestamp": when.isoformat(),
            "active_node_ids": ["n1"],
            "active_node_count": 1,
        }

    lattice.app.handlers[("GET", "/api/temporal/snapshot")] = snapshot
    response, rpc = lattice.temporal.Snapshot.with_call(
        temporal_pb2.SnapshotRequest(at="not-a-timestamp")
    )

    assert rpc.code() == grpc.StatusCode.OK
    assert lattice.app.calls[-1].query["at"] == "not-a-timestamp"
    assert response.timestamp != "not-a-timestamp"
    parsed = datetime.fromisoformat(response.timestamp)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    assert abs((now - parsed).total_seconds()) < 10
    assert list(response.active_node_ids) == ["n1"]

    lattice.temporal.Snapshot(temporal_pb2.SnapshotRequest())
    assert "at" not in lattice.app.calls[-1].query


def test_diff_bounds_and_distance_history_map_the_route_body(lattice):
    def diff(hit):
        assert hit.query["from_time"] == "2020"
        assert hit.query["to_time"] == "2021"
        return 200, {
            "from_time": "2020-01-01T00:00:00",
            "to_time": "2021-01-01T00:00:00",
            "added_nodes": ["b"],
            "removed_nodes": ["a"],
        }

    def bounds(_hit):
        return 200, {"min": None, "max": "2024-01-01"}

    def history(hit):
        assert hit.query["metric"] == "weighted"
        return 200, {
            "source_id": "a",
            "target_id": "b",
            "metric": "weighted",
            "history": [
                {"timestamp": "t", "hop_count": None, "distance_band": "distant"}
            ],
            "events": [
                {
                    "timestamp": "t",
                    "event_type": "convergence",
                    "hop_count_before": 3,
                    "hop_count_after": 1,
                    "description": "closer",
                }
            ],
        }

    lattice.app.handlers[("GET", "/api/temporal/diff")] = diff
    lattice.app.handlers[("GET", "/api/temporal/bounds")] = bounds
    lattice.app.handlers[("GET", "/api/temporal/distance-history")] = history

    diff_response = lattice.temporal.Diff(
        temporal_pb2.DiffRequest(from_time="2020", to_time="2021")
    )
    assert list(diff_response.added_nodes) == ["b"]
    assert list(diff_response.removed_nodes) == ["a"]

    bounds_response = lattice.temporal.Bounds(temporal_pb2.BoundsRequest())
    assert not bounds_response.HasField("min")
    assert bounds_response.max == "2024-01-01"

    history_response = lattice.temporal.DistanceHistory(
        temporal_pb2.DistanceHistoryRequest(source="a", target="b", metric="weighted")
    )
    assert not history_response.history[0].HasField("hop_count")
    assert history_response.events[0].event_type == (
        temporal_pb2.DISTANCE_EVENT_CONVERGENCE
    )
    assert history_response.events[0].hop_count_before == 3


def test_patterns_import_error_is_http_200_and_an_empty_list(lattice, monkeypatch):
    import semantica.kg as kg

    monkeypatch.delattr(kg, "TemporalPatternDetector")

    def patterns(_hit):
        result = asyncio.run(temporal_patterns(None))
        return 200, result.model_dump(mode="json")

    lattice.app.handlers[("GET", "/api/temporal/patterns")] = patterns
    response, rpc = lattice.temporal.Patterns.with_call(temporal_pb2.PatternsRequest())

    assert rpc.code() == grpc.StatusCode.OK
    assert list(response.patterns) == []
    assert lattice.app.calls[-1].status == 200


def test_pattern_detector_failure_stays_internal(lattice):
    def patterns(_hit):
        return 500, {"detail": "Temporal pattern detection failed"}

    lattice.app.handlers[("GET", "/api/temporal/patterns")] = patterns
    with pytest.raises(grpc.RpcError) as err:
        lattice.temporal.Patterns(temporal_pb2.PatternsRequest())
    assert err.value.code() == grpc.StatusCode.INTERNAL


def test_analytics_partial_is_status_207_not_a_json_field(lattice):
    def partial(_hit):
        return 207, {"centrality": {"degree": 1}, "community": {"error": "nope"}}

    def complete(_hit):
        return 200, {"centrality": {"degree": 1}, "partial": True}

    lattice.app.handlers[("GET", "/api/analytics")] = partial
    response, rpc = lattice.analytics.Get.with_call(
        analytics_pb2.AnalyticsRequest(metrics=["centrality", "community"])
    )
    assert rpc.code() == grpc.StatusCode.OK
    assert response.partial is True
    assert response.community.fields["error"].string_value == "nope"
    assert lattice.app.calls[-1].query["metrics"] == "centrality,community"

    lattice.app.handlers[("GET", "/api/analytics")] = complete
    response, rpc = lattice.analytics.Get.with_call(analytics_pb2.AnalyticsRequest())
    assert rpc.code() == grpc.StatusCode.OK
    assert response.partial is False
    assert "metrics" not in lattice.app.calls[-1].query


def test_validate_false_stays_ok_and_total_failure_is_internal(lattice):
    def report(_hit):
        return 200, {
            "valid": False,
            "error_count": 1,
            "warning_count": 0,
            "issues": [{"severity": "error", "message": "boom"}],
        }

    lattice.app.handlers[("GET", "/api/analytics/validation")] = report
    response, rpc = lattice.analytics.Validate.with_call(
        analytics_pb2.ValidateAnalyticsRequest()
    )
    assert rpc.code() == grpc.StatusCode.OK
    assert response.valid is False
    assert response.issues[0].message == "boom"
    assert not response.issues[0].HasField("node_id")

    def failed(_hit):
        return 500, {"detail": "All requested analytics metrics failed to compute"}

    lattice.app.handlers[("GET", "/api/analytics")] = failed
    with pytest.raises(grpc.RpcError) as err:
        lattice.analytics.Get(analytics_pb2.AnalyticsRequest(metrics=["centrality"]))
    assert err.value.code() == grpc.StatusCode.INTERNAL


@pytest.mark.parametrize("kind", [ImportError, RuntimeError])
def test_reason_infer_facts_errors_are_http_200_and_grpc_ok(lattice, monkeypatch, kind):
    class _Broken:
        def __init__(self, **kwargs):
            return None

        def infer_facts(self, facts, rules=None):
            raise kind("infer_facts failed")

    monkeypatch.setattr("semantica.reasoning.reasoner.Reasoner", _Broken)

    def reason(hit):
        assert hit.path == "/api/reason"
        body = ReasoningRequest.model_validate(hit.body)
        result = asyncio.run(run_reasoning(body, None))
        return 200, result.model_dump(mode="json")

    lattice.app.handlers[("POST", "/api/reason")] = reason
    response, rpc = lattice.enrichment.Reason.with_call(
        enrichment_pb2.ReasonRequest(
            facts=["Person(ada)"],
            rules=["IF Person(?x) THEN Human(?x)"],
        )
    )

    assert rpc.code() == grpc.StatusCode.OK
    assert list(response.inferred_facts) == ["Human(ada)"]
    assert response.rules_fired == 1
    assert response.mutated is False
    assert lattice.app.calls[-1].status == 200
    assert lattice.app.calls[-1].path == "/api/reason"


def test_reason_requires_a_project_only_when_it_writes(lattice):
    def reason(_hit):
        return 200, {
            "inferred_facts": [],
            "rules_fired": 0,
            "added_edges": 0,
            "mutated": False,
        }

    lattice.app.handlers[("POST", "/api/reason")] = reason
    lattice.enrichment.Reason(enrichment_pb2.ReasonRequest(apply_to_graph=False))
    assert lattice.app.calls[-1].body["mode"] == "forward"
    assert lattice.app.calls[-1].body["apply_to_graph"] is False

    with pytest.raises(grpc.RpcError) as err:
        lattice.enrichment.Reason(enrichment_pb2.ReasonRequest(apply_to_graph=True))
    assert err.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert len(lattice.app.calls) == 1

    lattice.enrichment.Reason(
        enrichment_pb2.ReasonRequest(apply_to_graph=True, inferred_edge_type="caused"),
        metadata=_PROJECT,
    )
    assert len(lattice.app.calls) == 2
    assert lattice.app.calls[-1].body["apply_to_graph"] is True
    assert lattice.app.calls[-1].body["inferred_edge_type"] == "caused"
    assert lattice.app.calls[-1].headers["x-signals-project"] == "hermes"


def test_extract_predict_links_and_dedup_do_not_require_a_project(lattice):
    def extract(hit):
        assert "x-signals-project" not in hit.headers
        return 200, {"entities": [{"text": "Ada"}], "relations": []}

    def links(hit):
        return 200, {
            "node_id": hit.body["node_id"],
            "predictions": [
                {"target": "m", "score": 0.5, "type": "entity", "label": "M"}
            ],
        }

    def dedup(hit):
        return 200, {
            "duplicates": [
                {
                    "entity_a": "a",
                    "entity_b": {"id": "b"},
                    "similarity": 0.9,
                    "score": 0.4,
                }
            ],
            "total_flagged": 1,
            "_threshold": hit.body.get("threshold", "unset"),
        }

    lattice.app.handlers[("POST", "/api/enrich/extract")] = extract
    lattice.app.handlers[("POST", "/api/enrich/links")] = links
    lattice.app.handlers[("POST", "/api/enrich/dedup")] = dedup

    extracted = lattice.enrichment.Extract(enrichment_pb2.ExtractRequest(text="Ada"))
    assert extracted.entities[0].fields["text"].string_value == "Ada"

    lattice.enrichment.PredictLinks(
        enrichment_pb2.PredictLinksRequest(node_id="n", top_n=0, min_score=0)
    )
    assert "top_n" not in lattice.app.calls[-1].body
    assert lattice.app.calls[-1].body["min_score"] == 0
    predicted = lattice.enrichment.PredictLinks(
        enrichment_pb2.PredictLinksRequest(
            node_id="n", top_n=3, candidate_type="person", min_score=0.2
        )
    )
    assert lattice.app.calls[-1].body["top_n"] == 3
    assert lattice.app.calls[-1].body["candidate_type"] == "person"
    assert predicted.predictions[0].target == "m"

    lattice.enrichment.Dedup(enrichment_pb2.DedupRequest())
    assert "threshold" not in lattice.app.calls[-1].body
    zero = lattice.enrichment.Dedup(enrichment_pb2.DedupRequest(threshold=0))
    assert lattice.app.calls[-1].body["threshold"] == 0
    pair = zero.duplicates[0]
    assert pair.entity_a_id == "a"
    assert pair.entity_b_object.fields["id"].string_value == "b"
    assert pair.similarity == pytest.approx(0.9)
    assert pair.score == pytest.approx(0.4)


@pytest.mark.parametrize(
    "metadata",
    [(), (("x-signals-project", "   "),), (("x-signals-project", "p" * 201),)],
)
def test_merge_requires_a_usable_project(lattice, metadata):
    with pytest.raises(grpc.RpcError) as err:
        lattice.enrichment.Merge(
            enrichment_pb2.MergeRequest(primary_id="p", duplicate_ids=["d"]),
            metadata=metadata,
        )
    assert err.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert lattice.app.calls == []


def test_merge_maps_not_found_and_a_successful_body(lattice):
    def missing(_hit):
        return 404, {"detail": "Primary node 'p' not found"}

    lattice.app.handlers[("POST", "/api/enrich/merge")] = missing
    with pytest.raises(grpc.RpcError) as err:
        lattice.enrichment.Merge(
            enrichment_pb2.MergeRequest(primary_id="p", duplicate_ids=["d"]),
            metadata=_PROJECT,
        )
    assert err.value.code() == grpc.StatusCode.NOT_FOUND
    assert "Primary node" in err.value.details()

    def merged(_hit):
        return 200, {"merged_into": "p", "removed_ids": ["d"], "edges_updated": 2}

    lattice.app.handlers[("POST", "/api/enrich/merge")] = merged
    response = lattice.enrichment.Merge(
        enrichment_pb2.MergeRequest(primary_id="p", duplicate_ids=["d"]),
        metadata=_PROJECT,
    )
    assert response.merged_into == "p"
    assert list(response.removed_ids) == ["d"]
    assert response.edges_updated == 2


def test_annotation_create_and_delete_are_ok_and_require_a_project(lattice):
    with pytest.raises(grpc.RpcError) as err:
        lattice.annotations.Create(
            annotations_pb2.CreateAnnotationRequest(node_id="n", content="c")
        )
    assert err.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert lattice.app.calls == []

    def create(hit):
        assert hit.headers["x-signals-project"] == "hermes"
        assert "visibility" not in hit.body
        return 201, {
            "annotation_id": "a1",
            "node_id": "n",
            "content": "c",
            "tags": ["t"],
            "visibility": "public",
            "created_at": "now",
        }

    lattice.app.handlers[("POST", "/api/annotations")] = create
    created, rpc = lattice.annotations.Create.with_call(
        annotations_pb2.CreateAnnotationRequest(node_id="n", content="c", tags=["t"]),
        metadata=_PROJECT,
    )
    assert rpc.code() == grpc.StatusCode.OK
    assert created.annotation_id == "a1"
    assert lattice.app.calls[-1].status == 201

    def delete(_hit):
        return 204, None

    lattice.app.handlers[("DELETE", "/api/annotations/a%2F1")] = delete
    deleted, rpc = lattice.annotations.Delete.with_call(
        annotations_pb2.DeleteAnnotationRequest(annotation_id="a/1"),
        metadata=_PROJECT,
    )
    assert rpc.code() == grpc.StatusCode.OK
    assert deleted.ByteSize() == 0
    assert lattice.app.calls[-1].status == 204
    assert lattice.app.calls[-1].path == "/api/annotations/a%2F1"


def test_annotation_list_does_not_require_a_project(lattice):
    def listed(hit):
        assert hit.query["node_id"] == "n"
        return 200, [
            {
                "annotation_id": "a1",
                "node_id": "n",
                "content": "c",
                "tags": ["t"],
                "visibility": "public",
                "created_at": "now",
            }
        ]

    lattice.app.handlers[("GET", "/api/annotations")] = listed
    response = lattice.annotations.List(
        annotations_pb2.ListAnnotationsRequest(node_id="n")
    )
    assert response.annotations[0].content == "c"
    assert "x-signals-project" not in lattice.app.calls[-1].headers


def test_memories_are_unavailable_when_the_store_is_missing(lattice):
    def missing(_hit):
        return 503, {
            "detail": "AgentMemory is not configured for this Explorer instance."
        }

    lattice.app.handlers[("GET", "/api/memories")] = missing
    with pytest.raises(grpc.RpcError) as err:
        lattice.memories.List(memories_pb2.ListMemoriesRequest())
    assert err.value.code() == grpc.StatusCode.UNAVAILABLE
    assert "AgentMemory" in err.value.details()


def test_memories_response_uses_items(lattice):
    def listed(hit):
        return 200, {
            "items": [
                {
                    "id": "m1",
                    "type": "note",
                    "excerpt": "hello",
                    "updated_at": "t",
                }
            ],
            "total": 3,
            "skip": int(hit.query["skip"]),
            "limit": int(hit.query.get("limit") or 100),
        }

    lattice.app.handlers[("GET", "/api/memories")] = listed
    response = lattice.memories.List(memories_pb2.ListMemoriesRequest(skip=0, limit=0))
    assert lattice.app.calls[-1].query == {"skip": "0"}
    assert response.limit == 100
    assert response.items[0].id == "m1"
    assert response.items[0].excerpt == "hello"

    response = lattice.memories.List(memories_pb2.ListMemoriesRequest(skip=1, limit=5))
    assert lattice.app.calls[-1].query == {"skip": "1", "limit": "5"}
    assert response.total == 3
    assert response.skip == 1
    assert response.limit == 5


def test_peer_metadata_replaces_the_process_caller_env(lattice, monkeypatch):
    monkeypatch.setenv("SEMANTICA_CALLER_PROJECT", "stale")
    monkeypatch.setenv("SEMANTICA_API_KEY", "lab-key")

    def snapshot(_hit):
        return 200, {
            "timestamp": "t",
            "active_node_ids": [],
            "active_node_count": 0,
        }

    lattice.app.handlers[("GET", "/api/temporal/snapshot")] = snapshot
    lattice.temporal.Snapshot(temporal_pb2.SnapshotRequest())
    assert "x-signals-project" not in lattice.app.calls[-1].headers
    assert lattice.app.calls[-1].headers["x-api-key"] == "lab-key"

    lattice.temporal.Snapshot(
        temporal_pb2.SnapshotRequest(),
        metadata=(("x-signals-project", "hermes"),),
    )
    assert lattice.app.calls[-1].headers["x-signals-project"] == "hermes"


def test_dedup_and_predict_links_take_only_the_registrar_slot(lattice, monkeypatch):
    monkeypatch.setenv("SEMANTICA_HTTP_URL", lattice.base)
    reset_heavy_slots()
    enrich = next(
        item
        for item in semantica_api()
        if item.full_name == "zndx.semantica.v1.Enrichment"
    )
    server = grpc.server(futures_server())
    enrich.add_to_server(enrich.servicer, server)
    port = server.add_insecure_port("127.0.0.1:0")
    server.start()
    channel = grpc.insecure_channel(f"127.0.0.1:{port}")
    stub = enrichment_pb2_grpc.EnrichmentStub(channel)
    cases = (
        (
            "Dedup",
            "/api/enrich/dedup",
            enrichment_pb2.DedupRequest(),
            {"duplicates": [], "total_flagged": 0},
        ),
        (
            "PredictLinks",
            "/api/enrich/links",
            enrichment_pb2.PredictLinksRequest(node_id="n"),
            {"node_id": "n", "predictions": []},
        ),
    )
    try:
        for rpc_name, path, request, payload in cases:
            _fifth_heavy_call_is_exhausted(
                lattice, stub, rpc_name, path, request, payload
            )
    finally:
        lattice.app.release.set()
        channel.close()
        server.stop(0)
        reset_heavy_slots()


def _fifth_heavy_call_is_exhausted(lattice, stub, rpc_name, path, request, payload):
    lattice.app.release.clear()
    lattice.app.reset_traffic()

    def block(_hit):
        lattice.app.bump()
        lattice.app.release.wait(10)
        return 200, payload

    lattice.app.handlers[("POST", path)] = block
    errors = []

    def worker():
        try:
            getattr(stub, rpc_name)(request, timeout=15)
        except Exception as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    deadline = time.time() + 5
    while time.time() < deadline and lattice.app.entered() < 4:
        time.sleep(0.01)
    try:
        assert lattice.app.entered() == 4, errors
        with pytest.raises(grpc.RpcError) as err:
            getattr(stub, rpc_name)(request, timeout=2)
        assert err.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert lattice.app.entered() == 4
    finally:
        lattice.app.release.set()
        for thread in threads:
            thread.join(timeout=5)
    assert errors == []
