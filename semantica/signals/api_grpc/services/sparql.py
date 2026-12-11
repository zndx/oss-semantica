"""SPARQL Execute. Query failures stay in the body with status OK."""

from __future__ import annotations

from google.protobuf import json_format
from google.protobuf.struct_pb2 import Struct

from semantica.signals.api import SemanticaApi, caller_from_context
from semantica.signals.api_grpc.errors import reject_caller, upstream
from semantica.signals.api_grpc.limits import peer_deadline
from semantica.signals.wire.zndx.semantica.v1 import sparql_pb2, sparql_pb2_grpc

_EXECUTE_DEADLINE = 30.0


def _json_ready(value):
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {str(key): _json_ready(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_ready(item) for item in value]
    return str(value)


def _struct(row: dict) -> Struct:
    struct = Struct()
    json_format.ParseDict(_json_ready(row), struct)
    return struct


def _response(body) -> sparql_pb2.SparqlResponse:
    if not isinstance(body, dict):
        body = {}
    response = sparql_pb2.SparqlResponse(
        columns=[str(column) for column in (body.get("columns") or [])],
        total=int(body.get("total") or 0),
        truncated=bool(body.get("truncated") or False),
    )
    for row in body.get("rows") or []:
        if isinstance(row, dict):
            response.rows.append(_struct(row))
    if body.get("error") is not None:
        response.error = str(body["error"])
    if body.get("error_line") is not None:
        response.error_line = int(body["error_line"])
    if body.get("error_column") is not None:
        response.error_column = int(body["error_column"])
    return response


def build_native_service(api=None):
    """One Sparql servicer. Execute is heavy because of its name."""
    from signals_engine.types import NativeService

    client = api or SemanticaApi()

    class Servicer(sparql_pb2_grpc.SparqlServicer):
        def Execute(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers)
            _status, body = upstream(
                context,
                client,
                "POST",
                "/api/sparql",
                {"query": request.query},
                headers=headers,
                timeout=peer_deadline(context, _EXECUTE_DEADLINE),
            )
            return _response(body)

    full_name = sparql_pb2.DESCRIPTOR.services_by_name["Sparql"].full_name
    return NativeService(
        add_to_server=sparql_pb2_grpc.add_SparqlServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
