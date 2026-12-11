"""Unary ``zndx.semantica.v1.Vocabulary`` reads.

Import is a client stream and stays on the generated base until the next PR.
These three reads do not require ``x-signals-project``.
"""

from __future__ import annotations

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.messages import fill, json_list
from semantica.signals.api_grpc.upstream import call_upstream, query_string
from semantica.signals.wire.zndx.semantica.v1 import vocabulary_pb2, vocabulary_pb2_grpc

_SERVICE = "zndx.semantica.v1.Vocabulary"
_PREFIX = "/api/vocabulary"
_PAGE = 10.0


class VocabularyService(vocabulary_pb2_grpc.VocabularyServicer):
    def __init__(self, api: SemanticaApi | None = None) -> None:
        self.api = api or SemanticaApi()

    def _call(self, context, rpc: str, path: str):
        _status, body = call_upstream(
            self.api,
            context,
            method="GET",
            path=path,
            payload=None,
            cap=_PAGE,
            service=_SERVICE,
            rpc=rpc,
            require_project=False,
        )
        return body

    def _rows(self, message, field: str, body):
        for item in json_list(body):
            if isinstance(item, dict):
                fill(getattr(message, field).add(), item)
        return message

    def ListSchemes(self, request, context):
        body = self._call(context, "ListSchemes", _PREFIX + "/schemes")
        return self._rows(vocabulary_pb2.ListSchemesResponse(), "schemes", body)

    def ListConcepts(self, request, context):
        params: dict[str, object] = {"scheme": request.scheme}
        if request.HasField("search"):
            params["search"] = request.search
        body = self._call(
            context,
            "ListConcepts",
            _PREFIX + "/concepts" + query_string(params),
        )
        return self._rows(vocabulary_pb2.ListConceptsResponse(), "concepts", body)

    def GetHierarchy(self, request, context):
        body = self._call(
            context,
            "GetHierarchy",
            _PREFIX + "/hierarchy" + query_string({"scheme": request.scheme}),
        )
        return self._rows(vocabulary_pb2.GetHierarchyResponse(), "nodes", body)


def build_native_service(api: SemanticaApi | None = None):
    """One Vocabulary service. Ontology does not register this name."""
    from signals_engine.types import NativeService

    full_name = vocabulary_pb2.DESCRIPTOR.services_by_name["Vocabulary"].full_name
    return NativeService(
        add_to_server=vocabulary_pb2_grpc.add_VocabularyServicer_to_server,
        servicer=VocabularyService(api),
        full_name=full_name,
    )
