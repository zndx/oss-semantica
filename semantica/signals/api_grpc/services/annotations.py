"""Annotations. Create is HTTP 201 and Delete is HTTP 204; both are gRPC OK."""

from __future__ import annotations

from urllib.parse import quote

from google.protobuf import empty_pb2

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.upstream import (
    as_dict,
    call_http,
    require_project,
    with_query,
)
from semantica.signals.wire.zndx.semantica.v1 import (
    annotations_pb2,
    annotations_pb2_grpc,
)

_READ = 10.0
_CREATE = 30.0
_SERVICE = "Annotations"


def build_native_service(api: SemanticaApi | None = None):
    from signals_engine.types import NativeService

    client = api if api is not None else SemanticaApi()

    class Servicer(annotations_pb2_grpc.AnnotationsServicer):
        def List(self, request, context):
            params = [("node_id", request.node_id)] if request.node_id else []
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="List",
                method="GET",
                path=with_query("/api/annotations", params),
                cap=_READ,
            )
            return _listed(body)

        def Create(self, request, context):
            require_project(context, _SERVICE, "Create")
            payload = {
                "node_id": request.node_id,
                "content": request.content,
                "tags": list(request.tags),
            }
            if request.visibility:
                payload["visibility"] = request.visibility
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Create",
                method="POST",
                path="/api/annotations",
                payload=payload,
                cap=_CREATE,
            )
            return _annotation(as_dict(body))

        def Delete(self, request, context):
            require_project(context, _SERVICE, "Delete")
            quoted = quote(request.annotation_id, safe="")
            call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Delete",
                method="DELETE",
                path=f"/api/annotations/{quoted}",
                cap=_READ,
            )
            return empty_pb2.Empty()

    full_name = annotations_pb2.DESCRIPTOR.services_by_name["Annotations"].full_name
    return NativeService(
        add_to_server=annotations_pb2_grpc.add_AnnotationsServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )


def _listed(body) -> annotations_pb2.ListAnnotationsResponse:
    rows = body if isinstance(body, list) else []
    response = annotations_pb2.ListAnnotationsResponse()
    for item in rows:
        if isinstance(item, dict):
            response.annotations.append(_annotation(item))
    return response


def _annotation(item: dict) -> annotations_pb2.Annotation:
    message = annotations_pb2.Annotation(
        annotation_id=str(item.get("annotation_id") or ""),
        node_id=str(item.get("node_id") or ""),
        content=str(item.get("content") or ""),
        tags=[str(tag) for tag in item.get("tags") or []],
        visibility=str(item.get("visibility") or ""),
        created_at=str(item.get("created_at") or ""),
    )
    return message
