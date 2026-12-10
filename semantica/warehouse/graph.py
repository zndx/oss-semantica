"""Upsert the in-memory graph into Kudu through the local Postgres FDW."""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any

log = logging.getLogger("semantica.warehouse")

_INSTALL_HINT = (
    "psycopg is not installed. Install the warehouse extra: "
    "pip install 'semantica[warehouse]'"
)


class WarehouseGraph:
    """Mutation callback. INSERT on the tier0 foreign table is a Kudu upsert.

    ``REMOVE_*`` writes ``removed = 1``. The FDW does not DELETE rows.
    ``warehouse.v_node`` and ``warehouse.v_edge`` keep ``removed = 0``.
    The flag is an integer because ``kudu_scan`` cannot push a boolean NOT.
    """

    def __init__(self, dsn: str, graph: Any) -> None:
        self.dsn = dsn
        self.graph = graph
        self._lock = threading.Lock()
        self._conn: Any = None

    def close(self) -> None:
        with self._lock:
            conn = self._conn
            self._conn = None
        if conn is not None and not conn.closed:
            conn.close()

    def __call__(self, operation: str, entity_id: str, payload: dict) -> None:
        if not isinstance(payload, dict):
            payload = {}
        graph_id = str(getattr(self.graph, "graph_id", "") or "")
        if not graph_id:
            return
        # 0/1, not a boolean. kudu_scan cannot push `NOT removed`.
        removed = 1 if operation in {"REMOVE_NODE", "REMOVE_EDGE"} else 0
        now = time.time_ns()
        if operation in {"ADD_NODE", "UPDATE_NODE", "REMOVE_NODE"}:
            self._exec(
                """
                INSERT INTO semantica_node_tier0 (
                  graph_id, node_id, node_type, label, properties, updated_ns, removed
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                _node_row(graph_id, entity_id, payload, removed, now),
            )
        elif operation in {"ADD_EDGE", "UPDATE_EDGE", "REMOVE_EDGE"}:
            self._exec(
                """
                INSERT INTO semantica_edge_tier0 (
                  graph_id, edge_id, source_id, target_id, edge_type,
                  weight, properties, updated_ns, removed
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                _edge_row(graph_id, entity_id, payload, removed, now),
            )

    def register_graph(self, name: str = "") -> None:
        graph_id = str(getattr(self.graph, "graph_id", "") or "")
        if not graph_id:
            return
        self._exec(
            """
            INSERT INTO admin.graph (graph_id, name)
            VALUES (%s, %s)
            ON CONFLICT (graph_id) DO NOTHING
            """,
            (graph_id, name or ""),
        )

    def probe(self) -> None:
        """Fail startup when the tier0 foreign table is not installed."""
        self._exec("SELECT 1 FROM semantica_node_tier0 LIMIT 0", ())

    def hydrate(self, graph: Any) -> tuple[int, int]:
        """Load the newest live warehouse graph into an empty ``graph``.

        Returns ``(node_count, edge_count)``. A graph that already has nodes
        is left alone. Tombstones stay out because the read uses
        ``warehouse.v_node`` and ``warehouse.v_edge``.
        """
        if getattr(graph, "nodes", None):
            log.info(
                "skip hydration; graph %s already has %d nodes",
                getattr(graph, "graph_id", ""),
                len(graph.nodes),
            )
            return (0, 0)

        summaries = self._fetchall(
            """
            SELECT graph_id, max(updated_ns) AS updated_ns, count(*) AS n
            FROM warehouse.v_node
            GROUP BY graph_id
            """
        )
        graph_id = _choose_graph_id(summaries)
        if graph_id is None:
            log.info("warehouse has no live nodes; starting an empty graph")
            return (0, 0)

        chosen = self._fetchall(
            """
            SELECT node_id, node_type, label, properties, updated_ns
            FROM warehouse.v_node
            WHERE graph_id = %s
            """,
            (graph_id,),
        )
        edge_rows = self._fetchall(
            """
            SELECT edge_id, source_id, target_id, edge_type, weight, properties
            FROM warehouse.v_edge
            WHERE graph_id = %s
            """,
            (graph_id,),
        )
        nodes = []
        for row in chosen:
            node = _node_from_row(row)
            if node is not None:
                nodes.append(node)
        node_ids = {node.node_id for node in nodes}
        edges = []
        for row in edge_rows:
            edge = _edge_from_row(row)
            if edge is None:
                continue
            if edge.source_id not in node_ids or edge.target_id not in node_ids:
                log.warning(
                    "skip warehouse edge %s; endpoint is not a live node",
                    edge.edge_id,
                )
                continue
            edges.append(edge)
        graph.restore_snapshot(graph_id=graph_id, nodes=nodes, edges=edges)
        log.info(
            "hydrated graph %s from Kudu tier0: %d nodes, %d edges",
            graph_id,
            len(nodes),
            len(edges),
        )
        return (len(nodes), len(edges))

    def _fetchall(self, sql: str, params: tuple = ()) -> list[dict]:
        with self._lock:
            conn = self._connect()
            try:
                cursor = conn.execute(sql, params)
                rows = cursor.fetchall()
                conn.commit()
            except Exception:
                conn.rollback()
                self._conn = None
                conn.close()
                raise
        return [dict(row) for row in rows]

    def _exec(self, sql: str, params: tuple) -> None:
        with self._lock:
            conn = self._connect()
            try:
                conn.execute(sql, params)
                conn.commit()
            except Exception:
                conn.rollback()
                self._conn = None
                conn.close()
                raise

    def _connect(self):
        if self._conn is not None and not self._conn.closed:
            return self._conn
        try:
            import psycopg
        except ImportError as exc:
            raise RuntimeError(_INSTALL_HINT) from exc
        from psycopg.rows import dict_row

        self._conn = psycopg.connect(self.dsn, row_factory=dict_row)
        return self._conn


def attach_warehouse(graph: Any, dsn: str) -> WarehouseGraph:
    """Register ``graph`` in ``admin.graph`` and store later mutations in Kudu.

    When the warehouse already has live rows, the empty graph adopts the
    graph id with the newest write and loads ``warehouse.v_node`` and
    ``warehouse.v_edge`` before the mutation callback is installed. A restart
    therefore keeps the ontology and the decisions. The load does not write
    those rows again.
    """
    writer = WarehouseGraph(dsn, graph)
    writer.probe()
    nodes, edges = writer.hydrate(graph)
    writer.register_graph()
    previous = getattr(graph, "mutation_callback", None)

    def chained(operation: str, entity_id: str, payload: dict) -> None:
        writer(operation, entity_id, payload)
        if callable(previous):
            previous(operation, entity_id, payload)

    graph.mutation_callback = chained
    log.info(
        "warehouse graph %s → Kudu tier0 via %s (hydrated %d nodes, %d edges)",
        graph.graph_id,
        _dsn_host(dsn),
        nodes,
        edges,
    )
    return writer


def _dsn_host(dsn: str) -> str:
    return dsn.split("@")[-1] if "@" in dsn else dsn


def _choose_graph_id(rows: list[dict]) -> str | None:
    """Pick the graph whose newest live row is the most recent.

    ``rows`` are the ``GROUP BY graph_id`` summary: ``updated_ns`` is the
    max write time and ``n`` is the live row count. A tie on ``updated_ns``
    goes to the graph with more live rows, then to the greater graph id.
    """
    best: tuple[int, int, str] | None = None
    for row in rows:
        graph_id = str(row.get("graph_id") or "").strip()
        if not graph_id:
            continue
        try:
            updated_ns = int(row.get("updated_ns") or 0)
        except (TypeError, ValueError):
            updated_ns = 0
        try:
            count = int(row.get("n") or 0)
        except (TypeError, ValueError):
            count = 0
        candidate = (updated_ns, count, graph_id)
        if best is None or candidate > best:
            best = candidate
    if best is None:
        return None
    return best[2]


def _properties(raw: Any) -> dict | None:
    """Return a property map, or ``None`` when the stored JSON is unusable."""
    if raw is None or raw == "":
        return {}
    if isinstance(raw, dict):
        return dict(raw)
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            log.warning("warehouse properties are not JSON; skipping the row")
            return None
        if isinstance(parsed, dict):
            return parsed
        return {}
    log.warning("warehouse properties have type %s; skipping the row", type(raw).__name__)
    return None


def _node_from_row(row: dict) -> Any:
    from semantica.context.context_graph import ContextNode

    node_id = str(row.get("node_id") or "").strip()
    if not node_id:
        return None
    props = _properties(row.get("properties"))
    if props is None:
        return None
    content = props.pop("content", None)
    if not isinstance(content, str) or not content.strip():
        label = row.get("label")
        content = label.strip() if isinstance(label, str) and label.strip() else node_id
    valid_from = props.pop("valid_from", None)
    valid_until = props.pop("valid_until", None)
    node_type = str(row.get("node_type") or "").strip() or "entity"
    stored = dict(props)
    return ContextNode(
        node_id=node_id,
        node_type=node_type,
        content=content,
        metadata=stored,
        properties=dict(stored),
        valid_from=valid_from if isinstance(valid_from, str) else None,
        valid_until=valid_until if isinstance(valid_until, str) else None,
    )


def _edge_from_row(row: dict) -> Any:
    from semantica.context.context_graph import ContextEdge

    source_id = str(row.get("source_id") or "").strip()
    target_id = str(row.get("target_id") or "").strip()
    edge_id = str(row.get("edge_id") or "").strip()
    if not source_id or not target_id or not edge_id:
        return None
    meta = _properties(row.get("properties"))
    if meta is None:
        meta = {}
    valid_from = meta.pop("valid_from", None)
    valid_until = meta.pop("valid_until", None)
    return ContextEdge(
        edge_id=edge_id,
        source_id=source_id,
        target_id=target_id,
        edge_type=str(row.get("edge_type") or "").strip() or "related_to",
        weight=row.get("weight", 1.0),
        metadata=meta,
        valid_from=valid_from if isinstance(valid_from, str) else None,
        valid_until=valid_until if isinstance(valid_until, str) else None,
    )


def _node_row(graph_id: str, entity_id: str, payload: dict, removed: int, now: int) -> tuple:
    props = payload.get("properties")
    if not isinstance(props, dict):
        props = {}
    content = props.get("content")
    label = content if isinstance(content, str) else ""
    return (
        graph_id,
        str(payload.get("id") or entity_id),
        str(payload.get("type") or ""),
        label[:500],
        json.dumps(props, default=str),
        now,
        removed,
    )


def _edge_row(graph_id: str, entity_id: str, payload: dict, removed: int, now: int) -> tuple:
    props = payload.get("properties")
    if not isinstance(props, dict):
        props = {}
    weight = payload.get("weight", 1.0)
    try:
        weight_f = float(weight)
    except (TypeError, ValueError):
        weight_f = 1.0
    return (
        graph_id,
        str(payload.get("id") or entity_id),
        str(payload.get("source_id") or ""),
        str(payload.get("target_id") or ""),
        str(payload.get("type") or ""),
        weight_f,
        json.dumps(props, default=str),
        now,
        removed,
    )
