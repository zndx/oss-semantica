"""Graph RPCs on the lattice port. They call HTTP; they do not read the graph."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterator
from typing import Any

import grpc
from google.protobuf.json_format import ParseDict
from google.protobuf.struct_pb2 import Struct

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.errors import map_upstream
from semantica.signals.api_grpc.metrics import (
    latency_ms,
    requests_total,
    resource_exhausted_total,
    unauthenticated_total,
    upstream_unavailable_total,
)
from semantica.signals.wire.zndx.semantica.v1 import (
    graph_pb2,
    graph_pb2_grpc,
    types_pb2,
)

log = logging.getLogger("semantica.signals.api_grpc")

# session.get_cached_embeddings. Outbound only; no RPC accepts a Node body.
VECTOR_KEYS = (
    "embedding",
    "embeddings",
    "vector",
    "node_embedding",
    "node2vec_embedding",
    "semantic_embedding",
    "reasoning_embedding",
)

_CALLER_HEADERS = (
    "x-signals-project",
    "x-signals-agent",
    "x-signals-run-id",
    "x-signals-tx-id",
)

# A chunk stays under 8 MiB and 100 nodes. The lattice frame is 64 MiB.
_CHUNK_NODES = 100
_CHUNK_BYTES = 8 * 1024 * 1024
_FRAME_BYTES = 64 * 1024 * 1024

_PATH_TO_HTTP = {
    graph_pb2.PATH_ALGORITHM_BFS: "bfs",
    graph_pb2.PATH_ALGORITHM_DIJKSTRA: "dijkstra",
}
_PATH_FROM_HTTP = {value: key for key, value in _PATH_TO_HTTP.items()}

_RANK_TO_HTTP = {
    graph_pb2.SEARCH_RANK_RELEVANCE: "relevance",
    graph_pb2.SEARCH_RANK_PROXIMITY: "proximity",
    graph_pb2.SEARCH_RANK_HYBRID: "hybrid",
}

_METRIC_TO_HTTP = {
    graph_pb2.DISTANCE_METRIC_HOPS: "hops",
    graph_pb2.DISTANCE_METRIC_WEIGHTED: "weighted",
    graph_pb2.DISTANCE_METRIC_SEMANTIC: "semantic",
}
_METRIC_FROM_HTTP = {value: key for key, value in _METRIC_TO_HTTP.items()}

_SERVICE = "Graph"


class _FrameTooLarge(Exception):
    """One Node cannot fit in the 64 MiB lattice frame."""


def _caller_headers(context) -> dict[str, str]:
    """Forward caller metadata when it is present. Reads do not require it."""
    found: dict[str, str] = {}
    for item in context.invocation_metadata() or []:
        key = str(item[0]).lower()
        if key not in _CALLER_HEADERS:
            continue
        text = str(item[1]).strip()
        if text:
            found[key] = text
    return found


def _coerce_vector(value: Any) -> list[float] | None:
    if isinstance(value, dict):
        for key in (
            "embedding",
            "embeddings",
            "vector",
            "values",
            "node2vec",
            "semantic",
        ):
            nested = _coerce_vector(value.get(key))
            if nested is not None:
                return nested
        return None
    if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
        return None
    vector: list[float] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            return None
        vector.append(float(item))
    return vector or None


def _as_struct(data: dict) -> Struct:
    message = Struct()
    ParseDict(data, message)
    return message


def node_from_json(raw: Any) -> types_pb2.Node:
    """Move the seven embedding keys out of properties into packed vectors."""
    if not isinstance(raw, dict):
        raw = {}
    properties = raw.get("properties")
    if not isinstance(properties, dict):
        properties = {}
    else:
        properties = dict(properties)
    vectors: dict[str, list[float]] = {}
    for key in VECTOR_KEYS:
        if key not in properties:
            continue
        vector = _coerce_vector(properties.pop(key))
        if vector is not None:
            vectors[key] = vector
    node = types_pb2.Node(
        id=str(raw.get("id") or ""),
        type=str(raw.get("type") or ""),
        content=str(raw.get("content") or ""),
    )
    if properties:
        node.properties.CopyFrom(_as_struct(properties))
    for name in ("valid_from", "valid_until"):
        value = raw.get(name)
        if value:
            setattr(node, name, str(value))
    for key, values in vectors.items():
        node.vectors[key].CopyFrom(types_pb2.Embedding(values=values))
    return node


def _edge_from_json(raw: Any) -> types_pb2.Edge:
    if not isinstance(raw, dict):
        raw = {}
    weight = raw.get("weight", 1.0)
    if weight is None:
        weight = 1.0
    edge = types_pb2.Edge(
        id=str(raw.get("id") or ""),
        family_id=str(raw.get("familyId") or raw.get("family_id") or ""),
        source=str(raw.get("source") or ""),
        target=str(raw.get("target") or ""),
        type=str(raw.get("type") or ""),
        weight=float(weight),
    )
    properties = raw.get("properties")
    if isinstance(properties, dict) and properties:
        edge.properties.CopyFrom(_as_struct(properties))
    for name in ("valid_from", "valid_until"):
        value = raw.get(name)
        if value:
            setattr(edge, name, str(value))
    return edge


def _page(body: Any) -> tuple[dict[str, Any], list[types_pb2.Node]]:
    if not isinstance(body, dict):
        body = {}
    cursor = body.get("next_cursor")
    header = {
        "total": int(body.get("total") or 0),
        "skip": int(body.get("skip") or 0),
        "limit": int(body.get("limit") or 0),
        "next_cursor": "" if cursor is None else str(cursor),
        "has_more": bool(body.get("has_more")),
    }
    raw_nodes = body.get("nodes") if isinstance(body.get("nodes"), list) else []
    return header, [node_from_json(item) for item in raw_nodes]


def _pack_chunk(nodes: list[types_pb2.Node], header: dict[str, Any] | None):
    chunk = graph_pb2.ListNodesChunk()
    if header is not None:
        chunk.page_header = True
        chunk.total = int(header["total"])
        chunk.skip = int(header["skip"])
        chunk.limit = int(header["limit"])
        chunk.next_cursor = str(header["next_cursor"])
        chunk.has_more = bool(header["has_more"])
    chunk.nodes.extend(nodes)
    return chunk


def iter_node_chunks(
    nodes: list[types_pb2.Node], header: dict[str, Any]
) -> Iterator[graph_pb2.ListNodesChunk]:
    """Split one HTTP page. A later oversized node does not reject earlier ones."""
    pending: list[types_pb2.Node] = []
    headed = True

    def flush() -> graph_pb2.ListNodesChunk:
        nonlocal pending, headed
        chunk = _pack_chunk(pending, header if headed else None)
        pending = []
        headed = False
        if chunk.ByteSize() > _FRAME_BYTES:
            raise _FrameTooLarge()
        return chunk

    if not nodes:
        yield flush()
        return

    for node in nodes:
        # Checked as the node is reached, not as a page-wide refusal.
        if node.ByteSize() > _FRAME_BYTES:
            raise _FrameTooLarge()
        if pending:
            trial = _pack_chunk(pending + [node], header if headed else None)
            if (
                len(pending) >= _CHUNK_NODES
                or trial.ByteSize() >= _CHUNK_BYTES
                or trial.ByteSize() > _FRAME_BYTES
            ):
                yield flush()
        pending.append(node)
        current = _pack_chunk(pending, header if headed else None)
        if current.ByteSize() > _FRAME_BYTES:
            raise _FrameTooLarge()
        if len(pending) >= _CHUNK_NODES or current.ByteSize() >= _CHUNK_BYTES:
            yield flush()
    if pending:
        yield flush()


def _neighbors(body: Any) -> graph_pb2.GetNeighborsResponse:
    # An empty list is the route's answer for a missing node. Do not invent a 404.
    items = body if isinstance(body, list) else []
    neighbors = []
    for item in items:
        if not isinstance(item, dict):
            continue
        weight = item.get("weight", 1.0)
        if weight is None:
            weight = 1.0
        neighbors.append(
            graph_pb2.Neighbor(
                id=str(item.get("id") or ""),
                type=str(item.get("type") or ""),
                content=str(item.get("content") or ""),
                relationship=str(item.get("relationship") or ""),
                weight=float(weight),
                hop=int(item.get("hop") or 1),
            )
        )
    return graph_pb2.GetNeighborsResponse(neighbors=neighbors)


def _edges(body: Any) -> graph_pb2.ListEdgesResponse:
    if not isinstance(body, dict):
        body = {}
    raw = body.get("edges") if isinstance(body.get("edges"), list) else []
    cursor = body.get("next_cursor")
    return graph_pb2.ListEdgesResponse(
        edges=[_edge_from_json(item) for item in raw],
        total=int(body.get("total") or 0),
        skip=int(body.get("skip") or 0),
        limit=int(body.get("limit") or 0),
        next_cursor="" if cursor is None else str(cursor),
        has_more=bool(body.get("has_more")),
    )


def _optional_float(message, field: str, body: dict) -> None:
    value = body.get(field)
    if value is not None:
        setattr(message, field, float(value))


def _path(body: Any) -> graph_pb2.Path:
    if not isinstance(body, dict):
        body = {}
    message = graph_pb2.Path(
        source=str(body.get("source") or ""),
        target=str(body.get("target") or ""),
        algorithm=_PATH_FROM_HTTP.get(
            str(body.get("algorithm") or ""),
            graph_pb2.PATH_ALGORITHM_UNSPECIFIED,
        ),
        path=[str(item) for item in body.get("path") or []],
        edge_ids=[str(item) for item in body.get("edge_ids") or []],
        total_weight=float(body.get("total_weight") or 0.0),
        directed=bool(body.get("directed", True)),
        hop_count=int(body.get("hop_count") or 0),
        distance_band=str(body.get("distance_band") or ""),
        alternative_path_count=int(body.get("alternative_path_count") or 0),
        interpretation=str(body.get("interpretation") or ""),
    )
    for field in ("semantic_similarity", "path_coherence_score", "confidence_decay"):
        _optional_float(message, field, body)
    bottleneck = body.get("bottleneck_node")
    if bottleneck:
        message.bottleneck_node = str(bottleneck)
    return message


def _search(body: Any) -> graph_pb2.SearchNodesResponse:
    if not isinstance(body, dict):
        body = {}
    hits = []
    raw = body.get("results") if isinstance(body.get("results"), list) else []
    for item in raw:
        if not isinstance(item, dict):
            continue
        hit = graph_pb2.SearchHit(
            node=node_from_json(item.get("node") or {}),
            score=float(item.get("score") or 0.0),
        )
        if item.get("hop_distance") is not None:
            hit.hop_distance = int(item["hop_distance"])
        _optional_float(hit, "semantic_similarity", item)
        hits.append(hit)
    return graph_pb2.SearchNodesResponse(
        results=hits,
        total=int(body.get("total") or 0),
        query=str(body.get("query") or ""),
    )


def _distance_rows(matrix: Any) -> list[graph_pb2.DistanceRow]:
    # Each cell stays on its own directed index. Do not copy (i, j) into (j, i).
    if not isinstance(matrix, list):
        return []
    rows = []
    for raw in matrix:
        cells: list[float] = []
        present: list[bool] = []
        if not isinstance(raw, list):
            raw = []
        for cell in raw:
            if cell is None:
                cells.append(0.0)
                present.append(False)
            else:
                cells.append(float(cell))
                present.append(True)
        rows.append(graph_pb2.DistanceRow(cells=cells, present=present))
    return rows


def _pairs(raw: Any) -> list[graph_pb2.UnreachablePair]:
    if not isinstance(raw, list):
        return []
    pairs = []
    for item in raw:
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            source, target = item[0], item[1]
        elif isinstance(item, dict):
            source = item.get("source", "")
            target = item.get("target", "")
        else:
            continue
        pairs.append(graph_pb2.UnreachablePair(source=str(source), target=str(target)))
    return pairs


def _distance(body: Any) -> graph_pb2.DistanceMatrixResponse:
    if not isinstance(body, dict):
        body = {}
    nodes = body.get("nodes") if isinstance(body.get("nodes"), list) else []
    return graph_pb2.DistanceMatrixResponse(
        nodes=[str(item) for item in nodes],
        metric=_METRIC_FROM_HTTP.get(
            str(body.get("metric") or ""),
            graph_pb2.DISTANCE_METRIC_UNSPECIFIED,
        ),
        matrix=_distance_rows(body.get("matrix")),
        unreachable_pairs=_pairs(body.get("unreachable_pairs")),
        computation_time_ms=float(body.get("computation_time_ms") or 0.0),
    )


def _semantic(body: Any) -> graph_pb2.SemanticNeighborhoodResponse:
    if not isinstance(body, dict):
        body = {}
    neighbors = []
    raw = body.get("neighbors") if isinstance(body.get("neighbors"), list) else []
    for item in raw:
        if not isinstance(item, dict):
            continue
        neighbor = graph_pb2.SemanticNeighbor(
            id=str(item.get("id") or ""),
            type=str(item.get("type") or ""),
            content=str(item.get("content") or ""),
            similarity=float(item.get("similarity") or 0.0),
        )
        if item.get("hop_distance") is not None:
            neighbor.hop_distance = int(item["hop_distance"])
        neighbors.append(neighbor)
    return graph_pb2.SemanticNeighborhoodResponse(
        anchor_node=str(body.get("anchor_node") or ""),
        neighbors=neighbors,
        total=int(body.get("total") or 0),
    )


def _stats(body: Any) -> graph_pb2.GraphStats:
    if not isinstance(body, dict):
        body = {}
    message = graph_pb2.GraphStats(
        node_count=int(body.get("node_count") or 0),
        edge_count=int(body.get("edge_count") or 0),
        density=float(body.get("density") or 0.0),
    )
    for key, value in (body.get("node_types") or {}).items():
        message.node_types[str(key)] = int(value)
    for key, value in (body.get("edge_types") or {}).items():
        message.edge_types[str(key)] = int(value)
    return message


def _byte_size(message: Any) -> int:
    size = getattr(message, "ByteSize", None)
    if not callable(size):
        return 0
    return int(size())


def _context_code(context) -> grpc.StatusCode:
    getter = getattr(context, "code", None)
    if not callable(getter):
        return grpc.StatusCode.OK
    try:
        current = getter()
    except Exception:
        return grpc.StatusCode.OK
    if current in (None, grpc.StatusCode.OK):
        return grpc.StatusCode.OK
    return current


class GraphServicer(graph_pb2_grpc.GraphServicer):
    def __init__(self, api: SemanticaApi) -> None:
        self._api = api

    def _record(
        self,
        method: str,
        request,
        started: float,
        code: grpc.StatusCode,
        http_status: int | None,
        labels: dict[str, str],
        response_bytes: int,
        detail: str,
    ) -> None:
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        requests_total.inc(service=_SERVICE, method=method, code=code.name)
        latency_ms.observe(elapsed_ms)
        if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
            resource_exhausted_total.inc(method=method)
        if http_status == 401:
            unauthenticated_total.inc()
        # 503 from a route is not ":8070 is down". Only a missing status is.
        if code == grpc.StatusCode.UNAVAILABLE and http_status is None:
            upstream_unavailable_total.inc()
        http_text = "-" if http_status is None else str(http_status)
        log.info(
            "lattice api service=%s method=%s project=%s agent=%s code=%s "
            "http_status=%s latency_ms=%.1f request_bytes=%d response_bytes=%d",
            _SERVICE,
            method,
            labels.get("x-signals-project", ""),
            labels.get("x-signals-agent", ""),
            code.name,
            http_text,
            elapsed_ms,
            _byte_size(request),
            response_bytes,
        )
        if code != grpc.StatusCode.OK and detail:
            log.debug("lattice api %s detail %s", method, detail[:200])

    def _fail_status(
        self,
        context,
        method: str,
        request,
        started: float,
        code: grpc.StatusCode,
        message: str,
        http_status: int | None,
        labels: dict[str, str],
        response_bytes: int = 0,
    ) -> None:
        self._record(
            method,
            request,
            started,
            code,
            http_status,
            labels,
            response_bytes,
            message,
        )
        context.abort(code, message)

    def _fail(self, context, method, request, started, exc, labels) -> None:
        mapped = map_upstream(exc)
        self._fail_status(
            context,
            method,
            request,
            started,
            mapped.code,
            mapped.message,
            mapped.http_status,
            labels,
        )

    def _ok(self, context, method, request, started, response, labels):
        self._record(
            method,
            request,
            started,
            grpc.StatusCode.OK,
            200,
            labels,
            _byte_size(response),
            "",
        )
        return response

    def _unary(self, context, method, request, started, labels, fetch, build):
        try:
            body = fetch()
        except Exception as exc:
            self._fail(context, method, request, started, exc, labels)
            return None
        return self._ok(context, method, request, started, build(body), labels)

    def _reject_bbox(self, request, context, started, labels) -> None:
        if not request.HasField("bbox"):
            return
        box = request.bbox
        if box.min_x > box.max_x or box.min_y > box.max_y:
            self._fail_status(
                context,
                "ListNodes",
                request,
                started,
                grpc.StatusCode.INVALID_ARGUMENT,
                "bbox minimum exceeds maximum",
                None,
                labels,
            )

    def ListNodes(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        self._reject_bbox(request, context, started, labels)
        bbox = None
        if request.HasField("bbox"):
            box = request.bbox
            bbox = f"{box.min_x},{box.min_y},{box.max_x},{box.max_y}"
        try:
            # One page. Chunking happens as the iterator is pulled.
            body = self._api.list_nodes(
                node_type=request.type if request.HasField("type") else None,
                search=request.search if request.HasField("search") else None,
                bbox=bbox,
                skip=request.skip,
                limit=request.limit or None,
                cursor=request.cursor if request.HasField("cursor") else None,
                headers=labels,
            )
            header, nodes = _page(body)
        except Exception as exc:
            self._fail(context, "ListNodes", request, started, exc, labels)
            return iter(())
        return _stream_nodes(self, context, request, started, labels, header, nodes)

    def GetNode(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        return self._unary(
            context,
            "GetNode",
            request,
            started,
            labels,
            lambda: self._api.get_node(request.node_id, headers=labels),
            node_from_json,
        )

    def GetNeighbors(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        depth = request.depth or None
        return self._unary(
            context,
            "GetNeighbors",
            request,
            started,
            labels,
            lambda: self._api.get_neighbors(
                request.node_id, depth=depth, headers=labels
            ),
            _neighbors,
        )

    def ListEdges(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        return self._unary(
            context,
            "ListEdges",
            request,
            started,
            labels,
            lambda: self._api.list_edges(
                edge_type=request.type if request.HasField("type") else None,
                source=request.source if request.HasField("source") else None,
                target=request.target if request.HasField("target") else None,
                skip=request.skip,
                limit=request.limit or None,
                cursor=request.cursor if request.HasField("cursor") else None,
                headers=labels,
            ),
            _edges,
        )

    def FindPath(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        directed = request.directed if request.HasField("directed") else None
        return self._unary(
            context,
            "FindPath",
            request,
            started,
            labels,
            lambda: self._api.find_path(
                request.source,
                request.target,
                algorithm=_PATH_TO_HTTP.get(request.algorithm),
                directed=directed,
                headers=labels,
            ),
            _path,
        )

    def SearchNodes(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        return self._unary(
            context,
            "SearchNodes",
            request,
            started,
            labels,
            lambda: self._api.search_graph(
                request.query,
                limit=request.limit or None,
                node_type=request.node_type if request.HasField("node_type") else None,
                min_confidence=(
                    request.min_confidence
                    if request.HasField("min_confidence")
                    else None
                ),
                tags=list(request.tags),
                anchor_node=(
                    request.anchor_node if request.HasField("anchor_node") else None
                ),
                max_hops=request.max_hops if request.HasField("max_hops") else None,
                rank_by=_RANK_TO_HTTP.get(request.rank_by),
                headers=labels,
            ),
            _search,
        )

    def DistanceMatrix(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        return self._unary(
            context,
            "DistanceMatrix",
            request,
            started,
            labels,
            lambda: self._api.distance_matrix(
                list(request.node_ids),
                metric=_METRIC_TO_HTTP.get(request.metric),
                headers=labels,
            ),
            _distance,
        )

    def SemanticNeighborhood(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        return self._unary(
            context,
            "SemanticNeighborhood",
            request,
            started,
            labels,
            lambda: self._api.semantic_neighborhood(
                request.node_id,
                top_k=request.top_k or None,
                min_similarity=request.min_similarity,
                headers=labels,
            ),
            _semantic,
        )

    def Stats(self, request, context):
        started = time.perf_counter()
        labels = _caller_headers(context)
        return self._unary(
            context,
            "Stats",
            request,
            started,
            labels,
            lambda: self._api.graph_stats(headers=labels),
            _stats,
        )


def _stream_nodes(servicer, context, request, started, labels, header, nodes):
    def generate():
        response_bytes = 0
        detail = ""
        try:
            for chunk in iter_node_chunks(nodes, header):
                response_bytes += chunk.ByteSize()
                yield chunk
        except _FrameTooLarge:
            detail = "node exceeds the 64 MiB frame"
            context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, detail)
        finally:
            code = _context_code(context)
            servicer._record(
                "ListNodes",
                request,
                started,
                code,
                200,
                labels,
                response_bytes,
                detail,
            )

    return generate()


def build_native_service(api: SemanticaApi | None = None):
    """Return the one Graph NativeService. The registrar does not flatten a sequence."""
    from signals_engine.types import NativeService

    client = api if api is not None else SemanticaApi()
    full_name = graph_pb2.DESCRIPTOR.services_by_name["Graph"].full_name
    return NativeService(
        add_to_server=graph_pb2_grpc.add_GraphServicer_to_server,
        servicer=GraphServicer(client),
        full_name=full_name,
    )
