"""Memories. A missing agent-memory store is HTTP 503, which is UNAVAILABLE."""

from __future__ import annotations

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.upstream import as_dict, call_http, with_query
from semantica.signals.wire.zndx.semantica.v1 import memories_pb2, memories_pb2_grpc

_CAP = 10.0
_SERVICE = "Memories"


def build_native_service(api: SemanticaApi | None = None):
    from signals_engine.types import NativeService

    client = api if api is not None else SemanticaApi()

    class Servicer(memories_pb2_grpc.MemoriesServicer):
        def List(self, request, context):
            params = [("skip", str(request.skip))]
            if request.limit:
                params.append(("limit", str(request.limit)))
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="List",
                method="GET",
                path=with_query("/api/memories", params),
                cap=_CAP,
            )
            return _listed(body)

    full_name = memories_pb2.DESCRIPTOR.services_by_name["Memories"].full_name
    return NativeService(
        add_to_server=memories_pb2_grpc.add_MemoriesServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )


def _listed(body) -> memories_pb2.MemoryListResponse:
    # MemoryListResponse.items, not a renamed list.
    data = as_dict(body)
    response = memories_pb2.MemoryListResponse(
        total=int(data.get("total") or 0),
        skip=int(data.get("skip") or 0),
        limit=int(data.get("limit") or 0),
    )
    for item in data.get("items") or []:
        if not isinstance(item, dict):
            continue
        memory = response.items.add()
        memory.id = str(item.get("id") or "")
        memory.type = str(item.get("type") or "")
        memory.excerpt = str(item.get("excerpt") or "")
        updated = item.get("updated_at")
        if updated is not None:
            memory.updated_at = str(updated)
    return response
