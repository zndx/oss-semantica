"""Health, process info, and the build stub. None of these write the graph."""

from __future__ import annotations

from google.protobuf.json_format import MessageToDict

from semantica.signals.api import SemanticaApi, caller_from_context
from semantica.signals.api_grpc.errors import reject_caller, upstream
from semantica.signals.api_grpc.limits import peer_deadline
from semantica.signals.api_grpc.upstream import as_dict
from semantica.signals.wire.zndx.semantica.v1 import info_pb2, info_pb2_grpc


def _health(body) -> info_pb2.GetHealthResponse:
    return info_pb2.GetHealthResponse(status=str(as_dict(body).get("status") or ""))


def _info(body) -> info_pb2.GetInfoResponse:
    data = as_dict(body)
    capabilities = data.get("capabilities")
    enabled = False
    if isinstance(capabilities, dict):
        enabled = bool(capabilities.get("agent_memory"))
    return info_pb2.GetInfoResponse(
        name=str(data.get("name") or ""),
        version=str(data.get("version") or ""),
        status=str(data.get("status") or ""),
        capabilities=info_pb2.Capabilities(agent_memory=enabled),
    )


def _build_body(request) -> dict:
    payload: dict = {"sources": list(request.sources)}
    if request.HasField("config"):
        payload["config"] = MessageToDict(request.config)
    return payload


def _accepted(body) -> info_pb2.BuildResponse:
    data = as_dict(body)
    return info_pb2.BuildResponse(
        status=str(data.get("status") or ""),
        message=str(data.get("message") or ""),
    )


def build_native_service(api: SemanticaApi | None = None):
    from signals_engine.types import NativeService

    client = api if api is not None else SemanticaApi()

    class Servicer(info_pb2_grpc.InfoServicer):
        def GetHealth(self, request, context):
            del request
            headers = caller_from_context(context)
            reject_caller(context, headers)
            _status, body = upstream(
                context,
                client,
                "GET",
                "/health",
                headers=headers,
                timeout=peer_deadline(context, None),
            )
            return _health(body)

        def GetInfo(self, request, context):
            del request
            headers = caller_from_context(context)
            reject_caller(context, headers)
            _status, body = upstream(
                context,
                client,
                "GET",
                "/api/info",
                headers=headers,
                timeout=peer_deadline(context, None),
            )
            return _info(body)

        def Build(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers)
            _status, body = upstream(
                context,
                client,
                "POST",
                "/build",
                _build_body(request),
                headers=headers,
                timeout=peer_deadline(context, None),
            )
            return _accepted(body)

    full_name = info_pb2.DESCRIPTOR.services_by_name["Info"].full_name
    return NativeService(
        add_to_server=info_pb2_grpc.add_InfoServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
