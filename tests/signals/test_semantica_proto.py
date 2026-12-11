"""Committed zndx.semantica.v1 stubs match grpc_tools.protoc."""

from __future__ import annotations

import hashlib
import importlib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PROTO_ROOT = ROOT / "semantica" / "signals" / "proto"
PROTO_DIR = PROTO_ROOT / "zndx" / "semantica" / "v1"
WIRE = ROOT / "semantica" / "signals" / "wire" / "zndx" / "semantica" / "v1"
WIRE_PKG = "semantica.signals.wire.zndx.semantica.v1"

_REWRITE_FROM = "from zndx.semantica.v1 import "
_REWRITE_TO = "from semantica.signals.wire.zndx.semantica.v1 import "

# Value 0 on these RPCs is a stream. Everything else in the catalog is unary.
_CLIENT_STREAMS = {
    ("Ontology", "Preview"),
    ("Ontology", "Load"),
    ("Ontology", "ValidateShacl"),
    ("Vocabulary", "Import"),
    ("Transfer", "Import"),
}
_SERVER_STREAMS = {
    ("Graph", "ListNodes"),
    ("Graph", "Watch"),
    ("Provenance", "ExportReport"),
    ("Transfer", "Export"),
    ("Transfer", "ExportDistances"),
}

_EXPECTED = {
    "Info": {"GetHealth", "GetInfo", "Build"},
    "Graph": {
        "ListNodes",
        "GetNode",
        "GetNeighbors",
        "ListEdges",
        "FindPath",
        "SearchNodes",
        "DistanceMatrix",
        "SemanticNeighborhood",
        "Stats",
        "Watch",
    },
    "Decisions": {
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
    },
    "Ontology": {
        "ListRegistry",
        "Preview",
        "Load",
        "Create",
        "Search",
        "GetGraph",
        "GetEntity",
        "ListSkosSchemes",
        "SearchSkos",
        "GetSkosConcept",
        "ListAlignments",
        "UpsertAlignment",
        "DeleteAlignment",
        "SuggestAlignments",
        "Health",
        "GenerateShacl",
        "ListShaclShapes",
        "ValidateShacl",
        "Remove",
        "Toggle",
        "Refresh",
        "SaveDraft",
        "ListDrafts",
        "GetDraft",
        "Propose",
        "ListProposals",
        "GetProposal",
        "Approve",
        "Reject",
        "Publish",
        "Comment",
        "ListVersions",
        "CompareVersions",
        "GetEntityAlignments",
    },
    "Vocabulary": {"ListSchemes", "ListConcepts", "GetHierarchy", "Import"},
    "Temporal": {"Snapshot", "Diff", "Patterns", "Bounds", "DistanceHistory"},
    "Analytics": {"Get", "Validate"},
    "Enrichment": {"Extract", "PredictLinks", "Dedup", "Reason", "Merge"},
    "Annotations": {"List", "Create", "Delete"},
    "Memories": {"List"},
    "Provenance": {"GetLineage", "ExportReport"},
    "Sparql": {"Execute"},
    "Markdown": {"Read", "Apply"},
    "Transfer": {"Import", "Export", "ExportDistances"},
}

_VECTOR_KEYS = (
    "embedding",
    "embeddings",
    "vector",
    "node_embedding",
    "node2vec_embedding",
    "semantic_embedding",
    "reasoning_embedding",
)


def _rewrite(text: str) -> str:
    return text.replace(_REWRITE_FROM, _REWRITE_TO)


def _proto_digest() -> dict[str, str]:
    return {
        path.name: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(PROTO_DIR.glob("*.proto"))
    }


def _load_modules():
    pytest.importorskip("grpc_tools")
    modules = []
    for path in sorted(WIRE.glob("*_pb2.py")):
        modules.append(importlib.import_module(f"{WIRE_PKG}.{path.stem}"))
    return modules


def test_proto_sources_ship_with_the_package():
    pyproject = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert 'requires-python = ">=3.10,<3.14"' in pyproject
    assert "signals/proto/zndx/semantica/v1/*.proto" in pyproject
    assert "grpcio-tools==1.84.0" in pyproject
    manifest = (ROOT / "MANIFEST.in").read_text(encoding="utf-8")
    assert "semantica/signals/proto" in manifest


def test_v1_does_not_import_the_engine_snapshot():
    for path in PROTO_DIR.glob("*.proto"):
        text = path.read_text(encoding="utf-8")
        assert "engine.proto" not in text
        assert "signals-protocol" not in text
        assert "min_semantic_similarity" not in text


def test_core_packages_do_not_import_the_stubs():
    banned = "semantica.signals.wire"
    for rel in ("semantica/signals/__init__.py", "semantica/signals/host.py"):
        assert banned not in (ROOT / rel).read_text(encoding="utf-8")
    for folder in ("explorer", "context", "warehouse"):
        for path in (ROOT / "semantica" / folder).rglob("*.py"):
            text = path.read_text(encoding="utf-8")
            assert banned not in text, path


def test_committed_stubs_match_protoc(tmp_path):
    grpc_tools = pytest.importorskip("grpc_tools")
    from grpc_tools import protoc

    before = _proto_digest()
    well_known = Path(grpc_tools.__file__).parent / "_proto"
    protos = sorted(PROTO_DIR.glob("*.proto"))
    # v1 compiles without signals_engine.include_dirs().
    rc = protoc.main(
        [
            "grpc_tools.protoc",
            f"-I{PROTO_ROOT}",
            f"-I{well_known}",
            f"--python_out={tmp_path}",
            f"--grpc_python_out={tmp_path}",
            *[str(path.relative_to(PROTO_ROOT)) for path in protos],
        ]
    )
    assert rc in (0, None)
    assert _proto_digest() == before

    generated = tmp_path / "zndx" / "semantica" / "v1"
    produced = sorted(
        path.name
        for path in generated.iterdir()
        if path.name.endswith(("_pb2.py", "_pb2_grpc.py"))
    )
    committed = sorted(
        path.name
        for path in WIRE.iterdir()
        if path.name.endswith(("_pb2.py", "_pb2_grpc.py"))
    )
    assert produced == committed
    assert not list(generated.glob("*.pyi"))
    for name in produced:
        fresh = _rewrite((generated / name).read_text(encoding="utf-8"))
        assert fresh == (WIRE / name).read_text(encoding="utf-8"), name


def test_catalog_and_hand_edits():
    modules = _load_modules()
    import semantica.signals.wire.zndx.semantica.v1.graph_pb2_grpc as graph_grpc

    assert graph_grpc.GraphStub is not None
    services = {}
    for module in modules:
        for service in module.DESCRIPTOR.services_by_name.values():
            services[service.name] = service
    assert set(services) == set(_EXPECTED)
    for name, methods in _EXPECTED.items():
        service = services[name]
        assert set(service.methods_by_name) == methods
        for method_name, method in service.methods_by_name.items():
            key = (name, method_name)
            assert method.client_streaming is (key in _CLIENT_STREAMS)
            assert method.server_streaming is (key in _SERVER_STREAMS)

    types = modules_by_name(modules, "types_pb2")
    graph = modules_by_name(modules, "graph_pb2")
    decisions = modules_by_name(modules, "decisions_pb2")
    analytics = modules_by_name(modules, "analytics_pb2")

    messages = types.DESCRIPTOR.message_types_by_name
    assert _numbers(messages["Embedding"]) == {"values": 1}
    assert messages["Embedding"].fields_by_name["values"].GetOptions().packed
    assert _numbers(messages["Node"]) == {
        "id": 1,
        "type": 2,
        "content": 3,
        "properties": 4,
        "valid_from": 5,
        "valid_until": 6,
        "vectors": 7,
    }
    assert messages["Edge"].fields_by_name["family_id"].json_name == "familyId"
    assert _numbers(messages["Edge"])["family_id"] == 2

    graph_messages = graph.DESCRIPTOR.message_types_by_name
    chunk = graph_messages["ListNodesChunk"]
    assert _numbers(chunk) == {
        "page_header": 1,
        "total": 2,
        "skip": 3,
        "limit": 4,
        "next_cursor": 5,
        "has_more": 6,
        "nodes": 7,
    }
    row = graph_messages["DistanceRow"]
    assert _numbers(row) == {"cells": 1, "present": 2}
    assert _numbers(graph_messages["UnreachablePair"]) == {"source": 1, "target": 2}
    assert (
        "min_semantic_similarity"
        not in graph_messages["SearchNodesRequest"].fields_by_name
    )

    decision_messages = decisions.DESCRIPTOR.message_types_by_name
    hit = decision_messages["PrecedentHit"]
    assert _numbers(hit) == {"decision": 1, "similarity": 2, "similarity_present": 3}
    record = decision_messages["RecordDecisionRequest"].fields_by_name
    for forbidden in ("caller_project", "caller_agent", "run_id", "tx_id"):
        assert forbidden not in record
    assert "caller_project" in decision_messages["Decision"].fields_by_name

    partial = analytics.DESCRIPTOR.message_types_by_name["AnalyticsResponse"]
    assert "partial" in partial.fields_by_name

    types_text = (PROTO_DIR / "types.proto").read_text(encoding="utf-8")
    for key in _VECTOR_KEYS:
        assert key in types_text
    graph_text = (PROTO_DIR / "graph.proto").read_text(encoding="utf-8")
    assert "page_header is true on the first message only" in graph_text
    assert "graph.py #1725" in graph_text
    analytics_text = (PROTO_DIR / "analytics.proto").read_text(encoding="utf-8")
    assert "Not a JSON body field" in analytics_text


def modules_by_name(modules, stem):
    for module in modules:
        if module.__name__.endswith("." + stem):
            return module
    raise AssertionError(stem)


def _numbers(message) -> dict[str, int]:
    return {field.name: field.number for field in message.fields}
