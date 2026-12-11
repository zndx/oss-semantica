"""Lattice caller headers are stamped onto the live graph object."""

import asyncio
import contextvars
import json

import pytest

pytest.importorskip("fastapi")

from fastapi import FastAPI
from starlette.testclient import TestClient

from semantica.context.context_graph import ContextGraph
from semantica.explorer import runtime
from semantica.explorer.app import create_app
from semantica.explorer.dependencies import caller_stamp
from semantica.explorer.runtime import install_mutation_bridge
from semantica.explorer.session import GraphSession
from semantica.warehouse.graph import _node_from_row


class _Tracking(dict):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.sets = []

    def __setitem__(self, key, value):
        self.sets.append((key, value))
        super().__setitem__(key, value)


def _graph_app():
    graph = ContextGraph(advanced_analytics=False)
    session = GraphSession(graph)
    app = create_app(session=session)
    return graph, session, app


def test_worker_submit_uses_copy_context_run():
    """A context-dropping executor still sees the request contextvar."""
    seen = {}
    probe = contextvars.ContextVar("lattice_probe", default="missing")

    async def drop_context(func, /, *args, **kwargs):
        seen["func"] = func

        def run():
            seen["value"] = func(*args, **kwargs)

        contextvars.Context().run(run)
        return seen["value"]

    original = runtime._submit
    runtime._submit = drop_context
    try:

        async def scenario():
            probe.set("from-request")
            return await runtime.to_thread(lambda: probe.get())

        assert asyncio.run(scenario()) == "from-request"
    finally:
        runtime._submit = original
    submitted = seen["func"]
    assert isinstance(submitted.__self__, contextvars.Context)
    assert submitted.__name__ == "run"


def test_to_dict_copy_does_not_change_the_stored_node():
    graph = ContextGraph(advanced_analytics=False)
    session = GraphSession(graph)
    seen = []

    def capture(operation, entity_id, payload):
        props = payload.get("properties") if isinstance(payload, dict) else None
        value = props.get("caller_project") if isinstance(props, dict) else None
        seen.append((operation, entity_id, value))

    graph.mutation_callback = capture
    app = FastAPI()
    install_mutation_bridge(app, session)
    bridge = app.state._semantica_mutation_bridge

    graph.add_node("n1", "entity", content="n1", caller_project="body")
    live = graph.nodes["n1"]
    copied = live.to_dict()
    copied["properties"]["caller_project"] = "forged-on-copy"
    assert live.properties["caller_project"] == "body"
    assert copied["properties"] is not live.properties

    same = _Tracking(caller_project="header")
    live.properties = same
    live.metadata = same
    token = caller_stamp.set({"caller_project": "header"})
    try:
        bridge(
            "UPDATE_NODE",
            "n1",
            {
                "id": "n1",
                "type": "entity",
                "properties": _Tracking(caller_project="header"),
            },
        )
    finally:
        caller_stamp.reset(token)
    assert same.sets == []

    changed = _Tracking(caller_project="body")
    live.properties = changed
    payload = {"id": "n1", "type": "entity", "properties": {"caller_project": "body"}}
    token = caller_stamp.set({"caller_project": "header", "run_id": "run-1"})
    try:
        bridge("UPDATE_NODE", "n1", payload)
    finally:
        caller_stamp.reset(token)
    assert changed["caller_project"] == "header"
    assert ("caller_project", "header") in changed.sets
    assert payload["properties"]["caller_project"] == "header"
    assert payload["properties"]["run_id"] == "run-1"
    assert seen[-1] == ("UPDATE_NODE", "n1", "header")

    token = caller_stamp.set({})
    try:
        bare = {"id": "n1", "type": "entity", "properties": {"note": "keep"}}
        bridge("UPDATE_NODE", "n1", bare)
    finally:
        caller_stamp.reset(token)
    assert "caller_project" not in bare["properties"]

    graph.add_node("a", "entity", content="a")
    graph.add_node("b", "entity", content="b")
    graph.add_edge("a", "b", "related_to", caller_project="edge-body")
    edge = next(edge for edge in graph.edges if edge.source_id == "a")
    detached = edge.to_dict()
    detached["properties"] = dict(detached["properties"])
    detached["properties"]["caller_project"] = "forged-on-copy"
    assert edge.metadata.get("caller_project") == "edge-body"
    token = caller_stamp.set({"caller_project": "header"})
    try:
        bridge("ADD_EDGE", edge.edge_id, detached)
    finally:
        caller_stamp.reset(token)
    assert edge.metadata["caller_project"] == "header"
    assert detached["properties"]["caller_project"] == "header"


def _header_on_both_maps(node):
    assert node.properties is not node.metadata
    assert node.properties["caller_project"] == "header"
    assert node.metadata["caller_project"] == "header"
    assert node.to_dict()["properties"]["caller_project"] == "header"


def test_split_property_maps_both_take_the_header():
    graph = ContextGraph(advanced_analytics=False)
    session = GraphSession(graph)
    app = FastAPI()
    install_mutation_bridge(app, session)
    token = caller_stamp.set({"caller_project": "header"})
    try:
        added = graph.add_nodes(
            [
                {
                    "id": "split",
                    "type": "entity",
                    "properties": {"content": "split", "caller_project": "body"},
                }
            ]
        )
    finally:
        caller_stamp.reset(token)
    assert added == 1
    _header_on_both_maps(graph.nodes["split"])

    hydrated = _node_from_row(
        {
            "node_id": "hydrated",
            "node_type": "entity",
            "label": "hydrated",
            "properties": {"content": "hydrated", "caller_project": "body"},
        }
    )
    assert hydrated.properties["caller_project"] == "body"
    assert hydrated.metadata["caller_project"] == "body"
    graph.restore_snapshot(graph_id="warehouse", nodes=[hydrated], edges=[])
    token = caller_stamp.set({"caller_project": "header"})
    try:
        app.state._semantica_mutation_bridge(
            "UPDATE_NODE",
            "hydrated",
            hydrated.to_dict(),
        )
    finally:
        caller_stamp.reset(token)
    _header_on_both_maps(graph.nodes["hydrated"])


def _import(client, node_id, properties, headers=None):
    payload = json.dumps(
        {
            "nodes": [{"id": node_id, "type": "entity", "properties": properties}],
            "edges": [],
        }
    )
    return client.post(
        "/api/import",
        files={"file": ("graph.json", payload, "application/json")},
        headers=headers or {},
    )


def test_get_node_returns_caller_project_without_restart():
    _graph, session, app = _graph_app()
    headers = {
        "X-Signals-Project": "hermes",
        "x-signals-agent": "overwatch",
        "x-signals-run-id": "run-9",
        "x-signals-tx-id": "tx-9",
    }
    with TestClient(app) as client:
        imported = _import(
            client,
            "specimen",
            {"content": "specimen", "caller_project": "forged"},
            headers,
        )
        assert imported.status_code == 200, imported.text
        fetched = client.get("/api/graph/node/specimen")
        assert fetched.status_code == 200, fetched.text
        props = fetched.json()["properties"]
        assert props["caller_project"] == "hermes"
        assert props["caller_agent"] == "overwatch"
        assert props["run_id"] == "run-9"
        assert props["tx_id"] == "tx-9"
        live = session.graph.nodes["specimen"]
        assert live.properties is not live.metadata
        assert live.properties["caller_project"] == "hermes"
        assert live.metadata["caller_project"] == "hermes"
        assert live.to_dict()["properties"]["caller_project"] == "hermes"
        copied = live.to_dict()
        copied["properties"]["caller_project"] = "forged-on-copy"
        assert live.properties["caller_project"] == "hermes"
        again = client.get("/api/graph/node/specimen")
        assert again.json()["properties"]["caller_project"] == "hermes"


def test_absent_headers_do_not_stamp_and_reads_stay_open():
    _graph, session, app = _graph_app()
    with TestClient(app) as client:
        assert client.get("/api/graph/nodes").status_code == 200
        imported = _import(client, "plain", {"content": "plain"})
        assert imported.status_code == 200, imported.text
        props = client.get("/api/graph/node/plain").json()["properties"]
        assert "caller_project" not in props
        assert "caller_project" not in session.graph.nodes["plain"].properties


def test_header_wins_on_a_worker_that_drops_context(monkeypatch):
    _graph, _session, app = _graph_app()

    async def drop_context(func, /, *args, **kwargs):
        box = {}

        def run():
            box["value"] = func(*args, **kwargs)

        contextvars.Context().run(run)
        return box["value"]

    with TestClient(app) as client:
        assert asyncio.to_thread is runtime.to_thread
        monkeypatch.setattr(runtime, "_submit", drop_context)
        response = client.post(
            "/api/decisions",
            json={
                "category": "ontology_request",
                "scenario": "A model supplied a different project.",
                "reasoning": "The header is the lattice caller.",
                "outcome": "accepted",
                "confidence": 0.8,
                "caller_project": "forged",
                "caller_agent": "forged-agent",
                "run_id": "forged-run",
                "tx_id": "forged-tx",
            },
            headers={
                "x-signals-project": "hermes",
                "x-signals-agent": "overwatch",
                "x-signals-run-id": "run-7",
                "x-signals-tx-id": "tx-7",
            },
        )
        assert response.status_code == 200, response.text
        decision_id = response.json()["decision_id"]
        assert response.json()["metadata"]["caller_project"] == "hermes"
        fetched = client.get(f"/api/graph/node/{decision_id}")
        assert fetched.status_code == 200, fetched.text
        props = fetched.json()["properties"]
        assert props["caller_project"] == "hermes"
        assert props["caller_agent"] == "overwatch"
        assert props["run_id"] == "run-7"
        assert props["tx_id"] == "tx-7"
