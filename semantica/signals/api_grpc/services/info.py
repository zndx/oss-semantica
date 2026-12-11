"""Health, process info, and the build stub. None of these write the graph."""

from __future__ import annotations

import os

from google.protobuf.json_format import MessageToDict

from semantica.signals.api import CALLER_FIELDS, SemanticaApi, caller_from_context
from semantica.signals.api_grpc.errors import reject_caller, upstream
from semantica.signals.api_grpc.limits import peer_deadline
from semantica.signals.wire.zndx.semantica.v1 import info_pb2, info_pb2_grpc


def _caller(context) -> dict[str, str] | None:
    """Invocation headers, keeping process caller headers the RPC omitted.

    ``None`` lets the client read ``SEMANTICA_CALLER_*``. A dict, including
    an empty one, would drop those.
    """
    found = caller_from_context(context)
    reject_caller(context, found)
    if not found:
        return None
    merged: dict[str, str] = {}
    for _attr, _field, header, env_name in CALLER_FIELDS:
        if header in found:
            continue
        value = (os.environ.get(env_name) or "").strip()
        if value:
            merged[header] = value
    merged.update(found)
    return merged


def _object(body) -> dict:
    return body if isinstance(body, dict) else {}


def _health(body) -> info_pb2.GetHealthResponse:
    return info_pb2.GetHealthResponse(status=str(_object(body).get("status") or ""))


def _info(body) -> info_pb2.GetInfoResponse:
    data = _object(body)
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
    data = _object(body)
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
            _status, body = upstream(
                context,
                client,
                "GET",
                "/health",
                headers=_caller(context),
                timeout=peer_deadline(context, None),
            )
            return _health(body)

        def GetInfo(self, request, context):
            del request
            _status, body = upstream(
                context,
                client,
                "GET",
                "/api/info",
                headers=_caller(context),
                timeout=peer_deadline(context, None),
            )
            return _info(body)

        def Build(self, request, context):
            _status, body = upstream(
                context,
                client,
                "POST",
                "/build",
                _build_body(request),
                headers=_caller(context),
                timeout=peer_deadline(context, None),
            )
            return _accepted(body)

    full_name = info_pb2.DESCRIPTOR.services_by_name["Info"].full_name
    return NativeService(
        add_to_server=info_pb2_grpc.add_InfoServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
