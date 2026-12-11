"""Enrichment and /api/reason. Heavy RPCs stay plain methods for the registrar."""

from __future__ import annotations

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.upstream import (
    as_dict,
    as_struct,
    call_http,
    require_project,
)
from semantica.signals.wire.zndx.semantica.v1 import enrichment_pb2, enrichment_pb2_grpc

_SHORT = 30.0
_HEAVY = 60.0
_SERVICE = "Enrichment"


def build_native_service(api: SemanticaApi | None = None):
    from signals_engine.types import NativeService

    client = api if api is not None else SemanticaApi()

    class Servicer(enrichment_pb2_grpc.EnrichmentServicer):
        def Extract(self, request, context):
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Extract",
                method="POST",
                path="/api/enrich/extract",
                payload={"text": request.text},
                cap=_SHORT,
            )
            return _extract(body)

        def PredictLinks(self, request, context):
            # Named PredictLinks so the registrar's heavy slot applies.
            payload: dict = {
                "node_id": request.node_id,
                "min_score": request.min_score,
            }
            if request.top_n:
                payload["top_n"] = request.top_n
            if request.HasField("candidate_type"):
                payload["candidate_type"] = request.candidate_type
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="PredictLinks",
                method="POST",
                path="/api/enrich/links",
                payload=payload,
                cap=_HEAVY,
            )
            return _links(body)

        def Dedup(self, request, context):
            # Named Dedup so the registrar's heavy slot applies. Zero is real.
            payload = {}
            if request.HasField("threshold"):
                payload["threshold"] = request.threshold
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Dedup",
                method="POST",
                path="/api/enrich/dedup",
                payload=payload,
                cap=_HEAVY,
            )
            return _dedup(body)

        def Reason(self, request, context):
            # The route returns 200 when infer_facts raises, including ImportError.
            if request.apply_to_graph:
                require_project(context, _SERVICE, "Reason")
            payload: dict = {
                "facts": list(request.facts),
                "rules": list(request.rules),
                "mode": request.mode or "forward",
                "apply_to_graph": bool(request.apply_to_graph),
            }
            if request.HasField("inferred_edge_type"):
                payload["inferred_edge_type"] = request.inferred_edge_type
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Reason",
                method="POST",
                path="/api/reason",
                payload=payload,
                cap=_SHORT,
            )
            return _reason(body)

        def Merge(self, request, context):
            require_project(context, _SERVICE, "Merge")
            _status, body = call_http(
                client,
                context,
                service=_SERVICE,
                rpc="Merge",
                method="POST",
                path="/api/enrich/merge",
                payload={
                    "primary_id": request.primary_id,
                    "duplicate_ids": list(request.duplicate_ids),
                },
                cap=_SHORT,
            )
            return _merge(body)

    full_name = enrichment_pb2.DESCRIPTOR.services_by_name["Enrichment"].full_name
    return NativeService(
        add_to_server=enrichment_pb2_grpc.add_EnrichmentServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )


def _extract(body) -> enrichment_pb2.ExtractResponse:
    data = as_dict(body)
    response = enrichment_pb2.ExtractResponse()
    for key in ("entities", "relations"):
        for item in data.get(key) or []:
            if not isinstance(item, dict):
                item = {"value": item}
            getattr(response, key).append(as_struct(item))
    return response


def _links(body) -> enrichment_pb2.PredictLinksResponse:
    data = as_dict(body)
    response = enrichment_pb2.PredictLinksResponse(
        node_id=str(data.get("node_id") or "")
    )
    for item in data.get("predictions") or []:
        if not isinstance(item, dict):
            continue
        pred = response.predictions.add()
        pred.target = str(item.get("target") or "")
        pred.score = float(item.get("score") or 0)
        pred.type = str(item.get("type") or "")
        pred.label = str(item.get("label") or "")
    return response


def _entity(pair, id_field: str, object_field: str, value) -> None:
    if isinstance(value, str):
        setattr(pair, id_field, value)
    elif isinstance(value, dict):
        getattr(pair, object_field).CopyFrom(as_struct(value))


def _dedup(body) -> enrichment_pb2.DedupResponse:
    data = as_dict(body)
    response = enrichment_pb2.DedupResponse(
        total_flagged=int(data.get("total_flagged") or 0)
    )
    for item in data.get("duplicates") or []:
        if not isinstance(item, dict):
            continue
        pair = response.duplicates.add()
        _entity(pair, "entity_a_id", "entity_a_object", item.get("entity_a"))
        _entity(pair, "entity_b_id", "entity_b_object", item.get("entity_b"))
        if item.get("similarity") is not None:
            pair.similarity = float(item["similarity"])
        if item.get("score") is not None:
            pair.score = float(item["score"])
    return response


def _reason(body) -> enrichment_pb2.ReasonResponse:
    data = as_dict(body)
    return enrichment_pb2.ReasonResponse(
        inferred_facts=[str(item) for item in data.get("inferred_facts") or []],
        rules_fired=int(data.get("rules_fired") or 0),
        added_edges=int(data.get("added_edges") or 0),
        mutated=bool(data.get("mutated")),
    )


def _merge(body) -> enrichment_pb2.MergeResponse:
    data = as_dict(body)
    return enrichment_pb2.MergeResponse(
        merged_into=str(data.get("merged_into") or ""),
        removed_ids=[str(item) for item in data.get("removed_ids") or []],
        edges_updated=int(data.get("edges_updated") or 0),
    )
