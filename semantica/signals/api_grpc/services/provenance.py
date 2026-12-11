"""Provenance lineage and the report download."""

from __future__ import annotations

import urllib.parse

from semantica.signals.api import RawBody, SemanticaApi, caller_from_context
from semantica.signals.api_grpc.errors import (
    content_disposition_filename,
    media_type,
    reject_caller,
    upstream,
)
from semantica.signals.api_grpc.limits import peer_deadline
from semantica.signals.wire.zndx.semantica.v1 import (
    provenance_pb2,
    provenance_pb2_grpc,
    types_pb2,
)

_CHUNK = 1024 * 1024
_OPTIONAL = (
    "parent_id",
    "source_document",
    "source_location",
    "source_quote",
    "checksum",
)


def _node(item: dict) -> provenance_pb2.ProvenanceNode:
    node = provenance_pb2.ProvenanceNode(
        id=str(item.get("id") or ""),
        label=str(item.get("label") or ""),
        prov_type=str(item.get("prov_type") or ""),
    )
    for field in _OPTIONAL:
        if item.get(field) is not None:
            setattr(node, field, str(item[field]))
    if item.get("confidence") is not None:
        node.confidence = float(item["confidence"])
    return node


def _edge(item: dict) -> provenance_pb2.ProvenanceEdge:
    return provenance_pb2.ProvenanceEdge(
        id=str(item.get("id") or ""),
        source=str(item.get("source") or ""),
        target=str(item.get("target") or ""),
        label=str(item.get("label") or ""),
        direction=str(item.get("direction") or ""),
    )


def _lineage(body) -> provenance_pb2.ProvenanceResponse:
    if not isinstance(body, dict):
        body = {}
    response = provenance_pb2.ProvenanceResponse()
    for item in body.get("nodes") or []:
        if isinstance(item, dict):
            response.nodes.append(_node(item))
    for item in body.get("edges") or []:
        if isinstance(item, dict):
            response.edges.append(_edge(item))
    if body.get("source") is not None:
        response.source = str(body["source"])
    return response


def _chunks(raw: RawBody):
    yield types_pb2.FileChunk(
        media_type=media_type(raw.media_type),
        filename=content_disposition_filename(raw.content_disposition),
    )
    body = raw.body or b""
    for start in range(0, len(body), _CHUNK):
        yield types_pb2.FileChunk(data=body[start : start + _CHUNK])


def build_native_service(api=None):
    """One Provenance servicer. The report stream is not a heavy method."""
    import grpc
    from signals_engine.types import NativeService

    client = api or SemanticaApi()

    class Servicer(provenance_pb2_grpc.ProvenanceServicer):
        def GetLineage(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers)
            path = "/api/provenance"
            if request.HasField("node_id"):
                quoted = urllib.parse.quote(request.node_id, safe="")
                path = f"{path}?node_id={quoted}"
            _status, body = upstream(
                context,
                client,
                "GET",
                path,
                headers=headers,
                timeout=peer_deadline(context, None),
            )
            return _lineage(body)

        def ExportReport(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers)
            if not request.node_id:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "node_id is required")
            report_format = (
                "markdown"
                if request.format == provenance_pb2.PROVENANCE_REPORT_MARKDOWN
                else "json"
            )
            quoted = urllib.parse.quote(request.node_id, safe="")
            path = f"/api/provenance/report?node_id={quoted}&format={report_format}"
            _status, raw = upstream(
                context,
                client,
                "GET",
                path,
                headers=headers,
                timeout=peer_deadline(context, None),
                raw=True,
            )
            return _chunks(raw)

    full_name = provenance_pb2.DESCRIPTOR.services_by_name["Provenance"].full_name
    return NativeService(
        add_to_server=provenance_pb2_grpc.add_ProvenanceServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
