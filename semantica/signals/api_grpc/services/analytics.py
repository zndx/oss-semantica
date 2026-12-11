"""Analytics. ``partial`` is the HTTP status 207, not a JSON field."""

from __future__ import annotations

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.upstream import (
    as_dict,
    as_struct,
    call_http,
    with_query,
)
from semantica.signals.wire.zndx.semantica.v1 import analytics_pb2, analytics_pb2_grpc

_CAP = 10.0
_SERVICE = "Analytics"
_METRICS = ("centrality", "community", "connectivity")


def build_native_service(api: SemanticaApi | None = None):
    from signals_engine.types import NativeService

    client = api if api is not None else SemanticaApi()

    class Servicer(analytics_pb2_grpc.AnalyticsServicer):
        def Get(self, request, context):
            params = []
            if request.metrics:
                params.append(("metrics", ",".join(request.metrics)))
            status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Get",
                method="GET",
                path=with_query("/api/analytics", params),
                cap=_CAP,
            )
            return _analytics(status, body)

        def Validate(self, request, context):
            # HTTP 200 with valid:false is the route's report, not INTERNAL.
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Validate",
                method="GET",
                path="/api/analytics/validation",
                cap=_CAP,
            )
            return _report(body)

    full_name = analytics_pb2.DESCRIPTOR.services_by_name["Analytics"].full_name
    return NativeService(
        add_to_server=analytics_pb2_grpc.add_AnalyticsServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )


def _analytics(status: int, body) -> analytics_pb2.AnalyticsResponse:
    data = as_dict(body)
    response = analytics_pb2.AnalyticsResponse(partial=status == 207)
    for name in _METRICS:
        value = data.get(name)
        if isinstance(value, dict):
            getattr(response, name).CopyFrom(as_struct(value))
    return response


def _report(body) -> analytics_pb2.ValidationReport:
    data = as_dict(body)
    response = analytics_pb2.ValidationReport(
        valid=bool(data.get("valid")),
        error_count=int(data.get("error_count") or 0),
        warning_count=int(data.get("warning_count") or 0),
    )
    for item in data.get("issues") or []:
        if not isinstance(item, dict):
            continue
        issue = response.issues.add()
        issue.severity = str(item.get("severity") or "")
        issue.message = str(item.get("message") or "")
        for field in ("node_id", "edge_source", "edge_target"):
            value = item.get(field)
            if isinstance(value, str):
                setattr(issue, field, value)
    return response
