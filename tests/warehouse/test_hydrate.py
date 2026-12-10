"""Startup loads the newest live warehouse graph and does not write it back."""

import json

from semantica.context.context_graph import ContextGraph
from semantica.warehouse.graph import WarehouseGraph


class _Cursor:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class _Conn:
    def __init__(self, handler):
        self.handler = handler
        self.closed = False
        self.statements = []

    def execute(self, sql, params=()):
        self.statements.append((sql, params))
        return _Cursor(self.handler(sql, params))

    def commit(self):
        return None

    def rollback(self):
        return None

    def close(self):
        self.closed = True


def _writer(handler) -> WarehouseGraph:
    writer = WarehouseGraph("postgresql://warehouse.test/semantica", ContextGraph())
    writer._conn = _Conn(handler)
    return writer


def _node_row(graph_id, node, updated_ns):
    payload = node.to_dict()
    return {
        "graph_id": graph_id,
        "node_id": payload["id"],
        "node_type": payload["type"],
        "label": payload["properties"].get("content") or "",
        "properties": json.dumps(payload["properties"]),
        "updated_ns": updated_ns,
    }


def _edge_row(edge):
    payload = edge.to_dict()
    return {
        "edge_id": payload["id"],
        "source_id": payload["source_id"],
        "target_id": payload["target_id"],
        "edge_type": payload["type"],
        "weight": payload["weight"],
        "properties": json.dumps(payload["properties"]),
    }


def _recorded_graph():
    source = ContextGraph(advanced_analytics=False)
    source.graph_id = "graph-live"
    first = source.record_decision(
        category="classification",
        scenario="Laboratory information management specimen lifecycle",
        reasoning="The loaded LIMS concept is the one specimen decisions cite.",
        outcome="classified_as_laboratory_domain",
        confidence=0.93,
        entities=["https://signals.zndx.org/sdg#LIMS"],
        decision_maker="lims-steward",
        metadata={"caller_project": "semantica", "run_id": "reload-2026-12-10"},
    )
    second = source.record_decision(
        category="release_authorization",
        scenario="Release a specimen with no lifecycle concept",
        reasoning="The custody gate is not met.",
        outcome="blocked",
        confidence=0.22,
        decision_maker="policy-gate",
        metadata={"caller_project": "semantica", "policy_result": "blocked"},
    )
    assert source.add_causal_relationship(first, second, "CAUSED")
    return source, first, second


def test_hydrate_restores_decisions_causal_chain_and_precedents():
    source, first, second = _recorded_graph()
    stale = ContextGraph(advanced_analytics=False)
    stale.add_node("old", "entity", content="stale")
    summaries = [
        {"graph_id": "graph-stale", "updated_ns": 10, "n": len(stale.nodes)},
        {"graph_id": "graph-live", "updated_ns": 50, "n": len(source.nodes)},
    ]
    node_rows = [_node_row("graph-live", node, 50) for node in source.nodes.values()]
    edge_rows = [_edge_row(edge) for edge in source.edges]
    calls = []

    def handler(sql, params):
        calls.append((sql, params))
        if "GROUP BY" in sql:
            return summaries
        if "warehouse.v_node" in sql:
            assert params == ("graph-live",)
            return node_rows
        if "warehouse.v_edge" in sql:
            assert params == ("graph-live",)
            return edge_rows
        return []

    restored = ContextGraph(advanced_analytics=False)
    restored.mutation_callback = lambda *args: calls.append(("callback", args))
    fresh_id = restored.graph_id
    writer = _writer(handler)
    nodes, edges = writer.hydrate(restored)

    assert restored.graph_id == "graph-live"
    assert restored.graph_id != fresh_id
    assert nodes == len(source.nodes)
    assert edges == len(source.edges)
    assert restored.nodes[first].properties["category"] == "classification"
    assert restored.nodes[first].properties["caller_project"] == "semantica"
    assert restored.nodes["https://signals.zndx.org/sdg#LIMS"].node_type == "entity"
    chain = restored.get_causal_chain(second, direction="upstream")
    assert [item.decision_id for item in chain] == [first]
    found = restored.find_precedents_by_scenario(
        "laboratory information management specimen",
        limit=3,
        similarity_threshold=0.05,
    )
    assert found[0]["decision"]["id"] == first
    assert not any(call[0] == "callback" for call in calls)
    assert any("warehouse.v_node" in sql for sql, _ in calls)
    assert any("warehouse.v_edge" in sql for sql, _ in calls)
    assert all("semantica_node_tier0" not in sql for sql, _ in calls)


def test_hydrate_skips_a_graph_that_already_has_nodes_and_a_dangling_edge():
    source, first, _second = _recorded_graph()
    summaries = [
        {"graph_id": "graph-live", "updated_ns": 5, "n": len(source.nodes)},
    ]
    node_rows = [_node_row("graph-live", node, 5) for node in source.nodes.values()]
    dangling = {
        "edge_id": "missing-edge",
        "source_id": first,
        "target_id": "http://example.org/missing",
        "edge_type": "CAUSED",
        "weight": 1.0,
        "properties": "{}",
    }

    def handler(sql, params):
        if "GROUP BY" in sql:
            return summaries
        if "warehouse.v_node" in sql:
            return node_rows
        if "warehouse.v_edge" in sql:
            return [_edge_row(edge) for edge in source.edges] + [dangling]
        return []

    occupied = ContextGraph(advanced_analytics=False)
    occupied.add_node("keep", "entity", content="already here")
    occupied_id = occupied.graph_id
    writer = _writer(handler)
    assert writer.hydrate(occupied) == (0, 0)
    assert occupied.graph_id == occupied_id
    assert "keep" in occupied.nodes

    empty = ContextGraph(advanced_analytics=False)
    writer.hydrate(empty)
    assert all(edge.target_id != "http://example.org/missing" for edge in empty.edges)
    assert "http://example.org/missing" not in empty.nodes


def test_register_happens_after_hydrate_and_later_writes_still_fire():
    source, first, second = _recorded_graph()
    node_rows = [_node_row("graph-live", node, 9) for node in source.nodes.values()]
    edge_rows = [_edge_row(edge) for edge in source.edges]
    bad = dict(node_rows[0])
    bad["node_id"] = "broken"
    bad["properties"] = "{not-json"
    node_rows.append(bad)
    summaries = [
        {"graph_id": "graph-older", "updated_ns": 1, "n": 3},
        {"graph_id": "graph-live", "updated_ns": 9, "n": len(node_rows)},
    ]
    seen = []

    def handler(sql, params):
        if "GROUP BY" in sql:
            return summaries
        if "warehouse.v_node" in sql:
            assert params == ("graph-live",)
            return node_rows
        if "warehouse.v_edge" in sql:
            return edge_rows
        return []

    graph = ContextGraph(advanced_analytics=False)
    graph.mutation_callback = lambda *args: seen.append(args[0])
    writer = WarehouseGraph("postgresql://warehouse.test/semantica", graph)
    writer._conn = _Conn(handler)
    nodes, edges = writer.hydrate(graph)
    writer.register_graph()
    previous = graph.mutation_callback

    def chained(operation, entity_id, payload):
        writer(operation, entity_id, payload)
        previous(operation, entity_id, payload)

    graph.mutation_callback = chained

    assert graph.graph_id == "graph-live"
    assert nodes == len(source.nodes)
    assert edges == len(source.edges)
    assert seen == []
    assert graph.nodes[second].properties["outcome"] == "blocked"
    assert any("INSERT INTO admin.graph" in sql for sql, _ in writer._conn.statements)
    graph.add_node("after", "entity", content="after hydrate")
    assert seen == ["ADD_NODE"]
    assert "broken" not in graph.nodes
    assert first in graph._decisions
