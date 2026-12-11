"""Mounted HTTP routes are an RPC or a named non-goal, and fields match."""

from __future__ import annotations

import inspect
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import get_args, get_origin

import pytest

pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from google.protobuf.json_format import MessageToDict  # noqa: E402
from pydantic import BaseModel  # noqa: E402

from semantica.explorer.schemas import (  # noqa: E402
    AnalyticsResponse,
    EdgeResponse,
    MarkdownDocumentResponse,
    MarkdownResourceRefResponse,
    MemoryListResponse,
    SearchRequest,
    SearchResultResponse,
)
from semantica.server import app as server_app  # noqa: E402
from semantica.signals.api import HttpError, SemanticaApi  # noqa: E402
from semantica.signals.api_grpc.services.graph import (  # noqa: E402
    build_native_service as graph_service,
)
from semantica.signals.api_grpc.services.info import (  # noqa: E402
    build_native_service as info_service,
)
from semantica.signals.wire.zndx.semantica.v1 import (  # noqa: E402
    analytics_pb2,
    graph_pb2,
    info_pb2,
    markdown_pb2,
    memories_pb2,
)

ROOT = Path(__file__).resolve().parents[2]
PROTO_DIR = ROOT / "semantica" / "signals" / "proto" / "zndx" / "semantica" / "v1"

# Login, the static bundle, the agent-run proxy, and the shadowed alignment
# handlers stay on HTTP. GET /api/health is not mounted here.
_NON_GOALS = {
    ("POST", "/api/login"),
    ("POST", "/api/logout"),
    ("GET", "/api/session"),
    ("POST", "/api/agent/runs"),
    ("GET", "/"),
    ("GET", "/{full_path:path}"),
    ("GET", "/assets"),
}

# Proto field whose HTTP name is not the field itself. The value's first
# segment has to be a Query() name, a path parameter, or a Pydantic field.
_FIELD_HTTP = {
    ("GET", "/api/graph/node/{node_id}/path", "source"): "node_id",
    ("POST", "/api/graph/search", "node_type"): "filters.type",
    ("POST", "/api/graph/search", "min_confidence"): "filters.min_confidence",
    ("POST", "/api/graph/search", "tags"): "filters.tags",
    ("POST", "/api/vocabulary/import", "filename"): "file",
    ("POST", "/api/vocabulary/import", "content"): "file",
    ("POST", "/api/import", "filename"): "file",
    ("POST", "/api/import", "content"): "file",
}

# Proto response fields that are not a Pydantic field of that message.
_RESPONSE_GAP = {
    ("Node", "vectors"),
    ("ListNodesChunk", "page_header"),
    ("AnalyticsResponse", "partial"),
    ("Decision", "decision_maker"),
    ("Decision", "caller_project"),
    ("Decision", "caller_agent"),
    ("Decision", "run_id"),
    ("Decision", "tx_id"),
    ("Decision", "policy_id"),
    ("Decision", "policy_result"),
    ("Decision", "extra"),
    ("PrecedentHit", "decision"),
    ("PrecedentHit", "similarity"),
    ("PrecedentHit", "similarity_present"),
    ("CausalStep", "id"),
    ("CausalStep", "type"),
    ("CausalStep", "content"),
    ("CausalStep", "relationship"),
    ("CausalStep", "hop"),
    ("CausalStep", "scenario"),
    ("CausalStep", "reasoning"),
    ("CausalStep", "outcome"),
    ("CausalStep", "confidence"),
    ("CausalStep", "decision_maker"),
    ("CausalStep", "caller_project"),
    ("CausalStep", "run_id"),
    ("CausalStep", "tx_id"),
    ("MarkdownDocument", "changed"),
    ("DistanceRow", "cells"),
    ("DistanceRow", "present"),
    ("FileChunk", "media_type"),
    ("FileChunk", "filename"),
    ("FileChunk", "data"),
    ("DuplicatePair", "entity_a_id"),
    ("DuplicatePair", "entity_a_object"),
    ("DuplicatePair", "entity_b_id"),
    ("DuplicatePair", "entity_b_object"),
}

_ROUTES = {
    ("GET", "/health"): "Info/GetHealth",
    ("GET", "/api/info"): "Info/GetInfo",
    ("POST", "/build"): "Info/Build",
    ("GET", "/api/graph/nodes"): "Graph/ListNodes",
    ("GET", "/api/graph/node"): "Graph/GetNode",
    ("GET", "/api/graph/node/{node_id}"): "Graph/GetNode",
    ("GET", "/api/graph/node/{node_id}/neighbors"): "Graph/GetNeighbors",
    ("GET", "/api/graph/edges"): "Graph/ListEdges",
    ("GET", "/api/graph/path"): "Graph/FindPath",
    ("GET", "/api/graph/node/{node_id}/path"): "Graph/FindPath",
    ("POST", "/api/graph/search"): "Graph/SearchNodes",
    ("POST", "/api/graph/distance-matrix"): "Graph/DistanceMatrix",
    ("GET", "/api/graph/semantic-neighborhood"): "Graph/SemanticNeighborhood",
    (
        "GET",
        "/api/graph/node/{node_id}/semantic-neighborhood",
    ): "Graph/SemanticNeighborhood",
    ("GET", "/api/graph/stats"): "Graph/Stats",
    ("WS", "/ws/graph-updates"): "Graph/Watch",
    ("GET", "/api/decisions"): "Decisions/List",
    ("GET", "/api/decisions/causal-distance"): "Decisions/CausalDistance",
    ("GET", "/api/decisions/precedents"): "Decisions/SearchPrecedents",
    ("GET", "/api/decisions/{decision_id}"): "Decisions/Get",
    ("GET", "/api/decisions/{decision_id}/chain"): "Decisions/Chain",
    ("GET", "/api/decisions/{decision_id}/explain"): "Decisions/Explain",
    ("POST", "/api/decisions"): "Decisions/Record",
    ("POST", "/api/decisions/link"): "Decisions/Link",
    ("GET", "/api/decisions/{decision_id}/precedents"): "Decisions/Precedents",
    ("GET", "/api/decisions/{decision_id}/compliance"): "Decisions/Compliance",
    ("GET", "/api/ontology/registry"): "Ontology/ListRegistry",
    ("POST", "/api/ontology/preview"): "Ontology/Preview",
    ("POST", "/api/ontology/load"): "Ontology/Load",
    ("POST", "/api/ontology/create"): "Ontology/Create",
    ("GET", "/api/ontology/search"): "Ontology/Search",
    ("GET", "/api/ontology/graph"): "Ontology/GetGraph",
    ("GET", "/api/ontology/entity/{entity_uri:path}"): "Ontology/GetEntity",
    ("GET", "/api/ontology/skos/schemes"): "Ontology/ListSkosSchemes",
    ("POST", "/api/ontology/skos/search"): "Ontology/SearchSkos",
    ("GET", "/api/ontology/skos/concept/{concept_uri:path}"): "Ontology/GetSkosConcept",
    ("GET", "/api/ontology/alignments"): "Ontology/ListAlignments",
    ("POST", "/api/ontology/alignments"): "Ontology/UpsertAlignment",
    ("DELETE", "/api/ontology/alignments"): "Ontology/DeleteAlignment",
    ("POST", "/api/ontology/suggest-alignments"): "Ontology/SuggestAlignments",
    ("GET", "/api/ontology/health"): "Ontology/Health",
    ("POST", "/api/ontology/shacl/generate"): "Ontology/GenerateShacl",
    ("GET", "/api/ontology/shacl/shapes"): "Ontology/ListShaclShapes",
    ("POST", "/api/ontology/shacl/validate"): "Ontology/ValidateShacl",
    ("DELETE", "/api/ontology/{ontology_uri:path}"): "Ontology/Remove",
    ("PATCH", "/api/ontology/{ontology_uri:path}/toggle"): "Ontology/Toggle",
    ("POST", "/api/ontology/{ontology_uri:path}/refresh"): "Ontology/Refresh",
    ("PATCH", "/api/ontology/draft"): "Ontology/SaveDraft",
    ("GET", "/api/ontology/drafts/{ontology_uri:path}"): "Ontology/ListDrafts",
    ("GET", "/api/ontology/draft/{draft_id}"): "Ontology/GetDraft",
    ("POST", "/api/ontology/propose"): "Ontology/Propose",
    ("GET", "/api/ontology/proposals"): "Ontology/ListProposals",
    ("GET", "/api/ontology/proposals/{proposal_id}"): "Ontology/GetProposal",
    ("POST", "/api/ontology/proposals/{proposal_id}/approve"): "Ontology/Approve",
    ("POST", "/api/ontology/proposals/{proposal_id}/reject"): "Ontology/Reject",
    ("POST", "/api/ontology/proposals/{proposal_id}/publish"): "Ontology/Publish",
    ("POST", "/api/ontology/proposals/{proposal_id}/comment"): "Ontology/Comment",
    ("GET", "/api/ontology/versions/{ontology_uri:path}"): "Ontology/ListVersions",
    (
        "POST",
        "/api/ontology/versions/{ontology_uri:path}/compare",
    ): "Ontology/CompareVersions",
    (
        "GET",
        "/api/ontology/alignments/{entity_uri:path}",
    ): "Ontology/GetEntityAlignments",
    ("GET", "/api/vocabulary/schemes"): "Vocabulary/ListSchemes",
    ("GET", "/api/vocabulary/concepts"): "Vocabulary/ListConcepts",
    ("GET", "/api/vocabulary/hierarchy"): "Vocabulary/GetHierarchy",
    ("POST", "/api/vocabulary/import"): "Vocabulary/Import",
    ("GET", "/api/temporal/snapshot"): "Temporal/Snapshot",
    ("GET", "/api/temporal/diff"): "Temporal/Diff",
    ("GET", "/api/temporal/patterns"): "Temporal/Patterns",
    ("GET", "/api/temporal/bounds"): "Temporal/Bounds",
    ("GET", "/api/temporal/distance-history"): "Temporal/DistanceHistory",
    ("GET", "/api/analytics"): "Analytics/Get",
    ("GET", "/api/analytics/validation"): "Analytics/Validate",
    ("POST", "/api/enrich/extract"): "Enrichment/Extract",
    ("POST", "/api/enrich/links"): "Enrichment/PredictLinks",
    ("POST", "/api/enrich/dedup"): "Enrichment/Dedup",
    ("POST", "/api/reason"): "Enrichment/Reason",
    ("POST", "/api/enrich/merge"): "Enrichment/Merge",
    ("GET", "/api/annotations"): "Annotations/List",
    ("POST", "/api/annotations"): "Annotations/Create",
    ("DELETE", "/api/annotations/{annotation_id}"): "Annotations/Delete",
    ("GET", "/api/memories"): "Memories/List",
    ("GET", "/api/provenance"): "Provenance/GetLineage",
    ("GET", "/api/provenance/"): "Provenance/GetLineage",
    ("GET", "/api/provenance/report"): "Provenance/ExportReport",
    ("POST", "/api/sparql"): "Sparql/Execute",
    ("GET", "/api/markdown/{kind}/{resource_id:path}"): "Markdown/Read",
    ("PUT", "/api/markdown/{kind}/{resource_id:path}"): "Markdown/Apply",
    ("POST", "/api/import"): "Transfer/Import",
    ("POST", "/api/export"): "Transfer/Export",
    ("POST", "/api/export/distance-enriched"): "Transfer/ExportDistances",
}


class _Abort(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.code = code


class _Context:
    def __init__(self, metadata=(), remaining=None):
        self._metadata = metadata
        self._remaining = remaining

    def invocation_metadata(self):
        return self._metadata

    def time_remaining(self):
        return self._remaining

    def abort(self, code, details):
        raise _Abort(code, details)


def _explicit_json_names() -> dict[tuple[str, str], str]:
    found: dict[tuple[str, str], str] = {}
    message = ""
    pattern = re.compile(r"\b(\w+)\s*=\s*\d+[^;\n]*\[json_name\s*=\s*\"([^\"]+)\"\]")
    for path in sorted(PROTO_DIR.glob("*.proto")):
        for line in path.read_text().splitlines():
            opened = re.match(r"\s*message\s+(\w+)\b", line)
            if opened:
                message = opened.group(1)
            named = pattern.search(line)
            if named and message:
                found[(message, named.group(1))] = named.group(2)
    return found


def _wire_name(explicit: dict[tuple[str, str], str], message: str, field) -> str:
    # Descriptor json_name is camelCase even when the option is unset.
    return explicit.get((message, field.name), field.name)


def _walk(routes):
    for route in routes:
        if type(route).__name__ == "_IncludedRouter":
            yield from _walk(route.original_router.routes)
            continue
        yield route


def _keys(route) -> list[tuple[str, str]]:
    if type(route).__name__ in {"APIWebSocketRoute", "WebSocketRoute"}:
        return [("WS", route.path)]
    found = []
    for method in getattr(route, "methods", None) or []:
        if method in {"HEAD", "OPTIONS"}:
            continue
        found.append((method, route.path))
    return found


def _is_model(value) -> bool:
    return isinstance(value, type) and issubclass(value, BaseModel)


def _model_names(model) -> set[str]:
    names: set[str] = set()
    for name, field in model.model_fields.items():
        names.add(name)
        alias = getattr(field, "alias", None)
        if isinstance(alias, str):
            names.add(alias)
        validation = getattr(field, "validation_alias", None)
        if isinstance(validation, str):
            names.add(validation)
    return names


def _annotation(param):
    info = getattr(param, "field_info", None)
    return getattr(info, "annotation", None)


def _form_keys(endpoint) -> set[str]:
    try:
        source = inspect.getsource(endpoint)
    except OSError:
        return set()
    return set(re.findall(r"""form\.get\(\s*["'](\w+)["']\s*\)""", source))


def _http_names(route) -> set[str]:
    names: set[str] = set()
    dependant = getattr(route, "dependant", None)
    if dependant is None:
        return names
    for param in list(dependant.query_params) + list(dependant.path_params):
        names.add(param.name)
    for param in dependant.body_params:
        annotation = _annotation(param)
        if _is_model(annotation):
            names.update(_model_names(annotation))
        else:
            names.add(param.name)
    names.update(_form_keys(route.endpoint))
    return names


def _shadowed(route) -> bool:
    endpoint = getattr(route, "endpoint", None)
    if endpoint is None:
        return False
    if endpoint.__name__ == "create_alignment":
        return True
    if endpoint.__name__ != "list_alignments":
        return False
    dependant = getattr(route, "dependant", None)
    if dependant is None:
        return False
    return any(param.name == "ontology_uri" for param in dependant.query_params)


def _framework(route) -> bool:
    endpoint = getattr(route, "endpoint", None)
    module = getattr(endpoint, "__module__", "") or ""
    return module.startswith("fastapi.") or module.startswith("starlette.")


def _proto_services() -> dict:
    from importlib import import_module
    from pkgutil import iter_modules

    import semantica.signals.wire.zndx.semantica.v1 as package

    found = {}
    prefix = package.__name__ + "."
    for info in iter_modules(package.__path__, prefix):
        if not info.name.endswith("_pb2"):
            continue
        module = import_module(info.name)
        for service in module.DESCRIPTOR.services_by_name.values():
            found[service.name] = service
    return found


def _response_shape(route):
    model = getattr(route, "response_model", None)
    origin = get_origin(model)
    if origin in (list, tuple):
        args = get_args(model)
        inner = args[0] if args else None
        return "list", inner if _is_model(inner) else None
    if _is_model(model):
        return "model", model
    return "none", None


def _mounted():
    live = []
    shadows = []
    for route in _walk(server_app.router.routes):
        if _framework(route):
            continue
        if _shadowed(route):
            shadows.append(route)
            continue
        for key in _keys(route):
            live.append((key, route))
    return live, shadows


def test_every_mounted_route_is_mapped_or_a_non_goal():
    live, shadows = _mounted()
    assert shadows, "shadowed alignment handlers were removed"
    assert any(route.endpoint.__name__ == "create_alignment" for route in shadows)
    assert any(route.endpoint.__name__ == "list_alignments" for route in shadows)
    missing = []
    seen = set()
    for key, _route in live:
        seen.add(key)
        if key in _NON_GOALS or key in _ROUTES:
            continue
        missing.append(key)
    assert not missing, "mounted but neither mapped nor a non-goal: " + ", ".join(
        f"{method} {path}" for method, path in sorted(missing)
    )
    absent = [key for key in _ROUTES if key not in seen]
    assert not absent, "mapped route is not mounted: " + ", ".join(
        f"{method} {path}" for method, path in sorted(absent)
    )
    assert ("POST", "/build") in seen
    assert _ROUTES[("POST", "/build")] == "Info/Build"
    assert ("GET", "/api/health") not in seen
    services = _proto_services()
    proto_rpcs = {
        f"{service.name}/{method.name}"
        for service in services.values()
        for method in service.methods
    }
    assert proto_rpcs == set(_ROUTES.values())
    for key in _NON_GOALS:
        assert key not in _ROUTES


def test_fields_match_query_and_pydantic_names():
    explicit = _explicit_json_names()
    assert explicit[("Edge", "family_id")] == "familyId"
    assert "familyId" in EdgeResponse.model_fields
    services = _proto_services()
    problems = []
    used_fields: set[tuple[str, str, str]] = set()
    compared = 0
    by_key = {}
    for key, route in _mounted()[0]:
        by_key.setdefault(key, route)
    for key, rpc in _ROUTES.items():
        route = by_key[key]
        http_names = _http_names(route)
        service_name, method_name = rpc.split("/", 1)
        method = services[service_name].methods_by_name[method_name]
        for field in method.input_type.fields:
            compared += 1
            wire = _wire_name(explicit, method.input_type.name, field)
            if wire in http_names:
                continue
            mapped = _FIELD_HTTP.get((key[0], key[1], wire))
            if mapped is None:
                problems.append(
                    f"{rpc} {key[0]} {key[1]} field {wire} "
                    f"is not a Query or body field {sorted(http_names)}"
                )
                continue
            used_fields.add((key[0], key[1], wire))
            root = mapped.split(".", 1)[0]
            if root not in http_names:
                problems.append(f"{rpc} maps {wire} to {mapped}, missing {root}")
        kind, model = _response_shape(route)
        if kind == "model" and model is not None:
            names = _model_names(model)
            message = method.output_type
            for field in message.fields:
                wire = _wire_name(explicit, message.name, field)
                if wire in names or (message.name, field.name) in _RESPONSE_GAP:
                    continue
                problems.append(
                    f"{rpc} response {message.name}.{wire} "
                    f"is not on {model.__name__}"
                )
        elif kind == "list" and model is not None:
            names = _model_names(model)
            repeated = [
                field
                for field in method.output_type.fields
                if field.message_type is not None
            ]
            if len(repeated) != 1:
                problems.append(f"{rpc} list response is not one repeated message")
                continue
            message = repeated[0].message_type
            for field in message.fields:
                wire = _wire_name(explicit, message.name, field)
                if wire in names or (message.name, field.name) in _RESPONSE_GAP:
                    continue
                problems.append(
                    f"{rpc} response {message.name}.{wire} "
                    f"is not on {model.__name__}"
                )
    unused = set(_FIELD_HTTP) - used_fields
    assert not unused, f"unused HTTP mappings: {sorted(unused)}"
    assert compared > 50
    assert not problems, "\n".join(problems)


def test_search_does_not_send_min_semantic_similarity():
    assert "min_semantic_similarity" in SearchRequest.model_fields
    assert "node_type" not in SearchRequest.model_fields
    assert "filters" in SearchRequest.model_fields
    request = graph_pb2.SearchNodesRequest.DESCRIPTOR
    assert "min_semantic_similarity" not in request.fields_by_name
    assert "node_type" in request.fields_by_name
    seen = {}

    def fake_call(method, path, payload=None, timeout=None, **kwargs):
        del method, path, timeout, kwargs
        seen["payload"] = payload
        return 200, {"results": [], "total": 0, "query": payload["query"]}

    api = SemanticaApi("http://127.0.0.1:9")
    api.call = fake_call
    graph_service(api).servicer.SearchNodes(
        graph_pb2.SearchNodesRequest(
            query="lims",
            node_type="entity",
            min_confidence=0.2,
            tags=["sdg"],
        ),
        _Context(),
    )
    assert seen["payload"]["filters"] == {
        "type": "entity",
        "min_confidence": 0.2,
        "tags": ["sdg"],
    }
    assert "min_semantic_similarity" not in seen["payload"]
    assert "node_type" not in seen["payload"]


def test_named_response_shapes_match_the_models():
    assert "partial" not in AnalyticsResponse.model_fields
    assert "partial" in analytics_pb2.AnalyticsResponse.DESCRIPTOR.fields_by_name
    assert "results" in SearchResultResponse.model_fields
    assert "results" in graph_pb2.SearchNodesResponse.DESCRIPTOR.fields_by_name
    assert "items" in MemoryListResponse.model_fields
    assert "items" in memories_pb2.MemoryListResponse.DESCRIPTOR.fields_by_name
    assert "resource" in MarkdownDocumentResponse.model_fields
    assert "kind" not in MarkdownDocumentResponse.model_fields
    assert "id" not in MarkdownDocumentResponse.model_fields
    assert {"kind", "id"} <= set(MarkdownResourceRefResponse.model_fields)
    resource = markdown_pb2.MarkdownDocument.DESCRIPTOR.fields_by_name["resource"]
    assert resource.message_type.name == "MarkdownResource"
    info = info_pb2.GetInfoResponse.DESCRIPTOR
    assert "agent_memory" not in info.fields_by_name
    caps = info.fields_by_name["capabilities"].message_type
    assert "agent_memory" in caps.fields_by_name
    assert "cells" in graph_pb2.DistanceRow.DESCRIPTOR.fields_by_name
    assert "present" in graph_pb2.DistanceRow.DESCRIPTOR.fields_by_name


def test_api_health_is_only_on_the_explorer_app():
    from semantica.explorer.app import create_app

    server_paths = {key for key, _route in _mounted()[0]}
    assert ("GET", "/api/health") not in server_paths
    explorer = create_app()
    found = False
    for route in _walk(explorer.router.routes):
        if ("GET", "/api/health") in _keys(route):
            found = True
    assert found
    assert ("GET", "/") in {
        key for route in _walk(explorer.router.routes) for key in _keys(route)
    }


def _serve(handler):
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    return httpd, thread


def test_get_info_reads_nested_agent_memory_including_false(monkeypatch):
    monkeypatch.delenv("SEMANTICA_CALLER_PROJECT", raising=False)
    monkeypatch.delenv("SEMANTICA_CALLER_AGENT", raising=False)
    monkeypatch.delenv("SEMANTICA_CALLER_RUN_ID", raising=False)
    monkeypatch.delenv("SEMANTICA_CALLER_TX_ID", raising=False)
    bodies = {
        "/api/info": {
            "name": "Semantica API",
            "version": "9.9.9",
            "status": "active",
            "agent_memory": True,
            "capabilities": {"agent_memory": False},
        }
    }
    seen = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return

        def do_GET(self):
            seen.append(self.path)
            payload = bodies[self.path.split("?", 1)[0]]
            raw = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

    httpd, thread = _serve(Handler)
    try:
        api = SemanticaApi(base=f"http://127.0.0.1:{httpd.server_address[1]}")
        response = info_service(api).servicer.GetInfo(
            info_pb2.GetInfoRequest(), _Context()
        )
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=2)
    assert seen == ["/api/info"]
    assert response.name == "Semantica API"
    assert response.version == "9.9.9"
    assert response.status == "active"
    assert response.capabilities.agent_memory is False
    encoded = MessageToDict(
        response,
        preserving_proto_field_name=True,
        always_print_fields_with_no_presence=True,
    )
    assert encoded["capabilities"]["agent_memory"] is False
    assert "agent_memory" not in encoded

    def true_call(method, path, payload=None, timeout=None, **kwargs):
        del method, path, payload, timeout, kwargs
        return 200, {
            "name": "Semantica API",
            "version": "1",
            "status": "active",
            "capabilities": {"agent_memory": True},
        }

    api = SemanticaApi("http://127.0.0.1:9")
    api.call = true_call
    enabled = info_service(api).servicer.GetInfo(info_pb2.GetInfoRequest(), _Context())
    assert enabled.capabilities.agent_memory is True


def test_info_deadlines_and_unauthenticated_build(monkeypatch):
    monkeypatch.setenv("SEMANTICA_CALLER_PROJECT", "env-project")
    monkeypatch.setenv("SEMANTICA_CALLER_AGENT", "env-agent")
    monkeypatch.delenv("SEMANTICA_CALLER_RUN_ID", raising=False)
    monkeypatch.delenv("SEMANTICA_CALLER_TX_ID", raising=False)
    monkeypatch.setenv("SEMANTICA_API_KEY", "lab-key")
    seen = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            return

        def _go(self):
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            seen.append(
                {
                    "method": self.command,
                    "path": self.path,
                    "headers": {
                        key.lower(): value for key, value in self.headers.items()
                    },
                    "body": raw,
                }
            )
            if self.path == "/build" and raw == b"fail":
                status, payload = 500, {"detail": "no"}
            elif self.path == "/health":
                status, payload = 200, {"status": "healthy"}
            elif self.path == "/build":
                status, payload = 200, {
                    "status": "accepted",
                    "message": "Knowledge base construction initiated",
                }
            else:
                status, payload = 404, {"detail": self.path}
            encoded = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self):
            self._go()

        def do_POST(self):
            self._go()

    httpd, thread = _serve(Handler)
    timeouts = []

    def wrapped(method, path, payload=None, timeout=None, **kwargs):
        timeouts.append(timeout)
        if path == "/build" and payload == {"sources": ["x"], "config": {"fail": True}}:
            raise HttpError(500, "build failed")
        return SemanticaApi.call(api, method, path, payload, timeout=timeout, **kwargs)

    try:
        api = SemanticaApi(
            base=f"http://127.0.0.1:{httpd.server_address[1]}", timeout=5
        )
        api.call = wrapped
        servicer = info_service(api).servicer
        health = servicer.GetHealth(info_pb2.GetHealthRequest(), _Context())
        assert health.status == "healthy"
        assert not any(name.startswith("x-signals-") for name in seen[-1]["headers"])
        assert seen[-1]["headers"]["x-api-key"] == "lab-key"
        built = servicer.Build(
            info_pb2.BuildRequest(sources=["a", "b"]),
            _Context(metadata=(("x-signals-project", "peer"),)),
        )
        assert built.status == "accepted"
        assert built.message == "Knowledge base construction initiated"
        body = json.loads(seen[-1]["body"])
        assert body == {"sources": ["a", "b"]}
        assert seen[-1]["headers"]["x-signals-project"] == "peer"
        assert "x-signals-agent" not in seen[-1]["headers"]
        assert "x-signals-run-id" not in seen[-1]["headers"]
        assert "x-signals-tx-id" not in seen[-1]["headers"]
        with pytest.raises(_Abort) as err:
            servicer.Build(
                info_pb2.BuildRequest(
                    sources=["x"],
                    config={"fail": True},
                ),
                _Context(),
            )
        assert err.value.code == grpc.StatusCode.INTERNAL
        servicer.GetHealth(info_pb2.GetHealthRequest(), _Context(remaining=12))
        servicer.GetHealth(info_pb2.GetHealthRequest(), _Context(remaining=None))
        servicer.GetHealth(info_pb2.GetHealthRequest(), _Context(remaining=9.22e18))
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=2)
    assert 12 in timeouts
    assert None in timeouts
    assert all(item is None or item <= 2**31 - 1 for item in timeouts)
    assert 9.22e18 not in timeouts
