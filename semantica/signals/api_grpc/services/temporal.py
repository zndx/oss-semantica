"""Temporal reads. A bad snapshot timestamp is the route's "now", not an RPC error."""

from __future__ import annotations

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.upstream import (
    as_dict,
    as_struct,
    call_http,
    with_query,
)
from semantica.signals.wire.zndx.semantica.v1 import temporal_pb2, temporal_pb2_grpc

_PAGE = 10.0
_HISTORY = 30.0
_SERVICE = "Temporal"

# The route emits these lowercase names. Anything else stays unspecified.
_EVENTS = {
    "convergence": temporal_pb2.DISTANCE_EVENT_CONVERGENCE,
    "divergence": temporal_pb2.DISTANCE_EVENT_DIVERGENCE,
    "disconnected": temporal_pb2.DISTANCE_EVENT_DISCONNECTED,
    "reconnected": temporal_pb2.DISTANCE_EVENT_RECONNECTED,
}


def build_native_service(api: SemanticaApi | None = None):
    """One Temporal service. The registrar wraps these method names."""
    from signals_engine.types import NativeService

    client = api if api is not None else SemanticaApi()

    class Servicer(temporal_pb2_grpc.TemporalServicer):
        def Snapshot(self, request, context):
            # Empty means now. A value the route cannot parse stays now too.
            params = [("at", request.at)] if request.at else []
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Snapshot",
                method="GET",
                path=with_query("/api/temporal/snapshot", params),
                cap=_PAGE,
            )
            return _snapshot(body)

        def Diff(self, request, context):
            params = [
                ("from_time", request.from_time),
                ("to_time", request.to_time),
            ]
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Diff",
                method="GET",
                path=with_query("/api/temporal/diff", params),
                cap=_PAGE,
            )
            return _diff(body)

        def Patterns(self, request, context):
            # ImportError on the route is HTTP 200 and an empty list.
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Patterns",
                method="GET",
                path="/api/temporal/patterns",
                cap=_PAGE,
            )
            response = temporal_pb2.PatternsResponse()
            for item in as_dict(body).get("patterns") or []:
                if not isinstance(item, dict):
                    item = {"value": item}
                response.patterns.append(as_struct(item))
            return response

        def Bounds(self, request, context):
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Bounds",
                method="GET",
                path="/api/temporal/bounds",
                cap=_PAGE,
            )
            return _bounds(body)

        def DistanceHistory(self, request, context):
            params = [("source", request.source), ("target", request.target)]
            if request.metric:
                params.append(("metric", request.metric))
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="DistanceHistory",
                method="GET",
                path=with_query("/api/temporal/distance-history", params),
                cap=_HISTORY,
            )
            return _history(body)

    full_name = temporal_pb2.DESCRIPTOR.services_by_name["Temporal"].full_name
    return NativeService(
        add_to_server=temporal_pb2_grpc.add_TemporalServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )


def _snapshot(body) -> temporal_pb2.SnapshotResponse:
    data = as_dict(body)
    ids = [str(item) for item in data.get("active_node_ids") or [] if item]
    count = data.get("active_node_count")
    return temporal_pb2.SnapshotResponse(
        timestamp=str(data.get("timestamp") or ""),
        active_node_ids=ids,
        active_node_count=len(ids) if count is None else int(count),
    )


def _diff(body) -> temporal_pb2.DiffResponse:
    data = as_dict(body)
    return temporal_pb2.DiffResponse(
        from_time=str(data.get("from_time") or ""),
        to_time=str(data.get("to_time") or ""),
        added_nodes=[str(item) for item in data.get("added_nodes") or []],
        removed_nodes=[str(item) for item in data.get("removed_nodes") or []],
    )


def _bounds(body) -> temporal_pb2.BoundsResponse:
    data = as_dict(body)
    response = temporal_pb2.BoundsResponse()
    if isinstance(data.get("min"), str):
        response.min = data["min"]
    if isinstance(data.get("max"), str):
        response.max = data["max"]
    return response


def _history(body) -> temporal_pb2.DistanceHistoryResponse:
    data = as_dict(body)
    response = temporal_pb2.DistanceHistoryResponse(
        source_id=str(data.get("source_id") or ""),
        target_id=str(data.get("target_id") or ""),
        metric=str(data.get("metric") or ""),
    )
    for item in data.get("history") or []:
        if not isinstance(item, dict):
            continue
        snap = response.history.add()
        snap.timestamp = str(item.get("timestamp") or "")
        snap.distance_band = str(item.get("distance_band") or "")
        if item.get("hop_count") is not None:
            snap.hop_count = int(item["hop_count"])
    for item in data.get("events") or []:
        if not isinstance(item, dict):
            continue
        event = response.events.add()
        event.timestamp = str(item.get("timestamp") or "")
        event.event_type = _EVENTS.get(
            str(item.get("event_type") or ""),
            temporal_pb2.DISTANCE_EVENT_UNSPECIFIED,
        )
        event.description = str(item.get("description") or "")
        if item.get("hop_count_before") is not None:
            event.hop_count_before = int(item["hop_count_before"])
        if item.get("hop_count_after") is not None:
            event.hop_count_after = int(item["hop_count_after"])
    return response
