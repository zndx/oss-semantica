"""Import, export, and the distance-enriched export."""

from __future__ import annotations

import os
import uuid

import grpc

from semantica.signals.api import RawBody, SemanticaApi, caller_from_context
from semantica.signals.api_grpc.errors import (
    content_disposition_filename,
    media_type,
    reject_caller,
    upstream,
)
from semantica.signals.api_grpc.limits import peer_deadline
from semantica.signals.api_grpc.metrics import resource_exhausted_total
from semantica.signals.wire.zndx.semantica.v1 import (
    transfer_pb2,
    transfer_pb2_grpc,
    types_pb2,
)

CHUNK_BYTES = 1024 * 1024
IMPORT_MAX_BYTES = 50 * 1024 * 1024
_DISTANCE_MAX_NODES = 200
_EXPORT_DEADLINE = 120.0
_EXPORT_FORMAT = {
    transfer_pb2.EXPORT_FORMAT_UNSPECIFIED: "json",
    transfer_pb2.EXPORT_FORMAT_JSON: "json",
    transfer_pb2.EXPORT_FORMAT_CSV: "csv",
    transfer_pb2.EXPORT_FORMAT_GRAPHML: "graphml",
    transfer_pb2.EXPORT_FORMAT_TURTLE: "turtle",
    transfer_pb2.EXPORT_FORMAT_NTRIPLES: "ntriples",
    transfer_pb2.EXPORT_FORMAT_RDFXML: "rdfxml",
    transfer_pb2.EXPORT_FORMAT_JSONLD: "jsonld",
}
_DEFAULT_INCLUDE = ("source_id", "target_id", "hop_count", "distance_band")


def _chunks(raw: RawBody):
    yield types_pb2.FileChunk(
        media_type=media_type(raw.media_type),
        filename=content_disposition_filename(raw.content_disposition),
    )
    body = raw.body or b""
    for start in range(0, len(body), CHUNK_BYTES):
        yield types_pb2.FileChunk(data=body[start : start + CHUNK_BYTES])


def _multipart(filename: str, content: bytes) -> tuple[bytes, str]:
    boundary = "semantica" + uuid.uuid4().hex
    header_name = (
        filename.replace("\\", "\\\\")
        .replace('"', "")
        .replace("\r", "")
        .replace("\n", "")
    )
    preamble = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{header_name}"\r\n'
        "Content-Type: application/octet-stream\r\n"
        "\r\n"
    ).encode()
    ending = f"\r\n--{boundary}--\r\n".encode()
    return preamble + content + ending, f"multipart/form-data; boundary={boundary}"


def _import_response(body) -> transfer_pb2.ImportResponse:
    if not isinstance(body, dict):
        body = {}
    response = transfer_pb2.ImportResponse(
        status=str(body.get("status") or ""),
        message=str(body.get("message") or ""),
        nodes_added=int(body.get("nodes_added") or 0),
        edges_added=int(body.get("edges_added") or 0),
    )
    if body.get("nodes_imported") is not None:
        response.nodes_imported = int(body["nodes_imported"])
    if body.get("edges_imported") is not None:
        response.edges_imported = int(body["edges_imported"])
    return response


def build_native_service(api=None):
    """One Transfer servicer. Export is heavy; ExportDistances is not."""
    from signals_engine.types import NativeService

    client = api or SemanticaApi()

    class Servicer(transfer_pb2_grpc.TransferServicer):
        def Import(self, request_iterator, context):
            headers = caller_from_context(context)
            reject_caller(context, headers, require_project=True)
            filename = ""
            parts: list[bytes] = []
            total = 0
            seen = False
            for message in request_iterator:
                if not seen:
                    seen = True
                    filename = message.filename or ""
                    extension = os.path.splitext(filename.lower())[1]
                    if extension not in {".json", ".csv"}:
                        context.abort(
                            grpc.StatusCode.INVALID_ARGUMENT,
                            "filename must end with .json or .csv",
                        )
                blob = bytes(message.content or b"")
                if len(blob) > CHUNK_BYTES:
                    context.abort(
                        grpc.StatusCode.INVALID_ARGUMENT, "chunk exceeds 1 MiB"
                    )
                total += len(blob)
                if total > IMPORT_MAX_BYTES:
                    resource_exhausted_total.inc(method="Import")
                    context.abort(
                        grpc.StatusCode.RESOURCE_EXHAUSTED, "resource exhausted"
                    )
                if blob:
                    parts.append(blob)
            if not seen:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "filename is required")
            payload, content_type = _multipart(filename, b"".join(parts))
            _status, body = upstream(
                context,
                client,
                "POST",
                "/api/import",
                headers=headers,
                timeout=peer_deadline(context, None),
                data=payload,
                content_type=content_type,
            )
            return _import_response(body)

        def Export(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers)
            payload: dict = {
                "format": _EXPORT_FORMAT.get(request.format, "json"),
            }
            node_ids = list(request.node_ids)
            if node_ids:
                payload["node_ids"] = node_ids
            _status, raw = upstream(
                context,
                client,
                "POST",
                "/api/export",
                payload,
                headers=headers,
                timeout=peer_deadline(context, _EXPORT_DEADLINE),
                raw=True,
            )
            return _chunks(raw)

        def ExportDistances(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers)
            node_subset = list(request.node_subset)
            if not node_subset:
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT, "node_subset is required"
                )
            if len(node_subset) > _DISTANCE_MAX_NODES:
                resource_exhausted_total.inc(method="ExportDistances")
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "resource exhausted")
            include = list(request.include) or list(_DEFAULT_INCLUDE)
            export_format = (
                "jsonl"
                if request.format == transfer_pb2.DISTANCE_EXPORT_FORMAT_JSONL
                else "csv"
            )
            _status, raw = upstream(
                context,
                client,
                "POST",
                "/api/export/distance-enriched",
                {
                    "format": export_format,
                    "node_subset": node_subset,
                    "include": include,
                },
                headers=headers,
                timeout=peer_deadline(context, _EXPORT_DEADLINE),
                raw=True,
            )
            return _chunks(raw)

    full_name = transfer_pb2.DESCRIPTOR.services_by_name["Transfer"].full_name
    return NativeService(
        add_to_server=transfer_pb2_grpc.add_TransferServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
