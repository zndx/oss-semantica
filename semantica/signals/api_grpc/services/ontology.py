"""``zndx.semantica.v1.Ontology`` RPCs.

Preview, Load, and ValidateShacl read a client stream and post one body.
The route fetches a URL and parses RDF. GetGraph and ValidateShacl are
ordinary methods so the registrar's heavy slot applies; this module does
not take it.
"""

from __future__ import annotations

from google.protobuf.json_format import MessageToDict

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.limits import shacl_deadline
from semantica.signals.api_grpc.messages import (
    edge_from_http,
    fill,
    json_list,
    node_from_http,
)
from semantica.signals.api_grpc.upstream import (
    CallerRejected,
    call_upstream,
    caller_headers,
    query_string,
    quote_iri,
)
from semantica.signals.wire.zndx.semantica.v1 import ontology_pb2, ontology_pb2_grpc

_SERVICE = "zndx.semantica.v1.Ontology"
_PREFIX = "/api/ontology"

# SuggestAlignments computes and does not require a project. Preview neither.
_MUTATIONS = frozenset(
    {
        "Load",
        "Create",
        "Remove",
        "Toggle",
        "Refresh",
        "UpsertAlignment",
        "DeleteAlignment",
        "SaveDraft",
        "Propose",
        "Approve",
        "Reject",
        "Publish",
        "Comment",
    }
)

_PAGE = 10.0
_WRITE = 30.0
_HEAVY = 60.0
_SLOW = 120.0

_STATUS_TO_HTTP = {
    ontology_pb2.ONTOLOGY_STATUS_PUBLISHED: "published",
    ontology_pb2.ONTOLOGY_STATUS_DRAFT: "draft",
    ontology_pb2.ONTOLOGY_STATUS_EXTERNAL: "external",
}
_MODE_TO_HTTP = {
    ontology_pb2.ONTOLOGY_CREATE_SCRATCH: "scratch",
    ontology_pb2.ONTOLOGY_CREATE_DATA: "data",
    ontology_pb2.ONTOLOGY_CREATE_TEXT: "text",
}
_RELATION_TO_HTTP = {
    ontology_pb2.ALIGNMENT_RELATION_OWL_EQUIVALENT_CLASS: "owl:equivalentClass",
    ontology_pb2.ALIGNMENT_RELATION_OWL_EQUIVALENT_PROPERTY: "owl:equivalentProperty",
    ontology_pb2.ALIGNMENT_RELATION_SKOS_EXACT_MATCH: "skos:exactMatch",
    ontology_pb2.ALIGNMENT_RELATION_SKOS_CLOSE_MATCH: "skos:closeMatch",
    ontology_pb2.ALIGNMENT_RELATION_SKOS_BROAD_MATCH: "skos:broadMatch",
    ontology_pb2.ALIGNMENT_RELATION_SKOS_NARROW_MATCH: "skos:narrowMatch",
    ontology_pb2.ALIGNMENT_RELATION_SKOS_RELATED_MATCH: "skos:relatedMatch",
}
_PROPOSAL_TO_HTTP = {
    ontology_pb2.PROPOSAL_STATE_DRAFT: "draft",
    ontology_pb2.PROPOSAL_STATE_PROPOSED: "proposed",
    ontology_pb2.PROPOSAL_STATE_APPROVED: "approved",
    ontology_pb2.PROPOSAL_STATE_PUBLISHED: "published",
    ontology_pb2.PROPOSAL_STATE_REJECTED: "rejected",
}
# Unspecified is strict, the same default the HTTP model uses.
_QUALITY_TO_HTTP = {
    ontology_pb2.SHACL_QUALITY_STANDARD: "standard",
    ontology_pb2.SHACL_QUALITY_STRICT: "strict",
}


def _invert(table: dict[int, str]) -> dict[str, int]:
    return {text: number for number, text in table.items()}


_ENUMS = {
    "OntologyStatus": _invert(_STATUS_TO_HTTP),
    "AlignmentRelation": _invert(_RELATION_TO_HTTP),
    "ProposalState": _invert(_PROPOSAL_TO_HTTP),
    "HealthStatus": {
        "ok": ontology_pb2.HEALTH_STATUS_OK,
        "warning": ontology_pb2.HEALTH_STATUS_WARNING,
        "critical": ontology_pb2.HEALTH_STATUS_CRITICAL,
        "unavailable": ontology_pb2.HEALTH_STATUS_UNAVAILABLE,
    },
    "HealthIssueSeverity": {
        "info": ontology_pb2.HEALTH_ISSUE_INFO,
        "warning": ontology_pb2.HEALTH_ISSUE_WARNING,
        "critical": ontology_pb2.HEALTH_ISSUE_CRITICAL,
    },
    "VersionState": {
        "draft": ontology_pb2.VERSION_STATE_DRAFT,
        "published": ontology_pb2.VERSION_STATE_PUBLISHED,
    },
    "ShaclStatus": {
        "success": ontology_pb2.SHACL_STATUS_SUCCESS,
        "unavailable": ontology_pb2.SHACL_STATUS_UNAVAILABLE,
        "error": ontology_pb2.SHACL_STATUS_ERROR,
    },
}


def _utf8(chunks: list[bytes]) -> str:
    if not chunks:
        return ""
    return b"".join(chunks).decode("utf-8", errors="replace")


def _peer_deadline(context) -> float | None:
    remaining = getattr(context, "time_remaining", None)
    if not callable(remaining):
        return None
    value = remaining()
    if value is None:
        return None
    return float(value)


def _preview_payload(messages) -> dict[str, object]:
    url = ""
    fmt = ""
    chunks: list[bytes] = []
    first = True
    for message in messages:
        if first:
            if message.HasField("url"):
                url = message.url
            if message.HasField("format"):
                fmt = message.format
            first = False
        if message.content:
            chunks.append(message.content)
    payload: dict[str, object] = {}
    if url:
        payload["url"] = url
    text = _utf8(chunks)
    if text:
        payload["content"] = text
    if fmt:
        payload["format"] = fmt
    return payload


def _load_payload(messages) -> dict[str, object]:
    url = ""
    fmt = ""
    name = ""
    description = ""
    tags: list[str] = []
    chunks: list[bytes] = []
    first = True
    for message in messages:
        if first:
            if message.HasField("url"):
                url = message.url
            if message.HasField("format"):
                fmt = message.format
            if message.HasField("name"):
                name = message.name
            if message.HasField("description"):
                description = message.description
            if message.tags:
                tags = list(message.tags)
            first = False
        if message.content:
            chunks.append(message.content)
    payload: dict[str, object] = {}
    if url:
        payload["url"] = url
    text = _utf8(chunks)
    if text:
        payload["content"] = text
    if fmt:
        payload["format"] = fmt
    if name:
        payload["name"] = name
    if description:
        payload["description"] = description
    if tags:
        payload["tags"] = tags
    return payload


def _validate_payload(messages) -> dict[str, object]:
    uri = ""
    chunks: list[bytes] = []
    first = True
    for message in messages:
        if first:
            if message.HasField("uri"):
                uri = message.uri
            first = False
        if message.shacl_turtle:
            chunks.append(message.shacl_turtle)
    payload: dict[str, object] = {"shacl_turtle": _utf8(chunks)}
    if uri:
        payload["uri"] = uri
    return payload


def _diff_json(diff) -> dict:
    body = {
        "added_classes": list(diff.added_classes),
        "removed_classes": list(diff.removed_classes),
        "added_properties": list(diff.added_properties),
        "removed_properties": list(diff.removed_properties),
    }
    for name in ("modified_classes", "modified_properties", "annotation_changes"):
        if diff.HasField(name):
            body[name] = MessageToDict(getattr(diff, name))
    for name in (
        "added_restrictions",
        "removed_restrictions",
        "added_axioms",
        "removed_axioms",
    ):
        items = getattr(diff, name)
        if items:
            body[name] = [MessageToDict(item) for item in items]
    return body


class OntologyService(ontology_pb2_grpc.OntologyServicer):
    def __init__(self, api: SemanticaApi | None = None) -> None:
        self.api = api or SemanticaApi()

    def _call(
        self,
        context,
        rpc: str,
        method: str,
        path: str,
        cap: float,
        payload=None,
        timeout: float | None = None,
    ):
        _status, body = call_upstream(
            self.api,
            context,
            method=method,
            path=path,
            payload=payload,
            cap=cap,
            service=_SERVICE,
            rpc=rpc,
            require_project=rpc in _MUTATIONS,
            timeout=timeout,
        )
        return body

    def _rows(self, message, field: str, body):
        for item in json_list(body):
            if isinstance(item, dict):
                fill(getattr(message, field).add(), item, _ENUMS)
        return message

    def _obj(self, message, body):
        if body is None:
            return message
        if not isinstance(body, dict):
            raise TypeError(f"expected a JSON object, got {type(body).__name__}")
        return fill(message, body, _ENUMS)

    def ListRegistry(self, request, context):
        params: dict[str, object] = {}
        if request.HasField("q"):
            params["q"] = request.q
        status = _STATUS_TO_HTTP.get(request.status)
        if status:
            params["status"] = status
        if request.HasField("format"):
            params["format"] = request.format
        body = self._call(
            context,
            "ListRegistry",
            "GET",
            _PREFIX + "/registry" + query_string(params),
            _HEAVY,
        )
        return self._rows(ontology_pb2.ListRegistryResponse(), "entries", body)

    def Preview(self, request_iterator, context):
        # The route fetches url. Posting it keeps 413 and 502 on that fetch.
        body = self._call(
            context,
            "Preview",
            "POST",
            _PREFIX + "/preview",
            _SLOW,
            _preview_payload(request_iterator),
        )
        return self._obj(ontology_pb2.OntologyPreview(), body)

    def Load(self, request_iterator, context):
        # A missing project is INVALID_ARGUMENT and must not read or post the upload.
        try:
            caller_headers(context, require_project=True)
        except CallerRejected:
            self._call(context, "Load", "POST", _PREFIX + "/load", _SLOW)
            return ontology_pb2.LoadResult()
        body = self._call(
            context,
            "Load",
            "POST",
            _PREFIX + "/load",
            _SLOW,
            _load_payload(request_iterator),
        )
        return self._obj(ontology_pb2.LoadResult(), body)

    def Create(self, request, context):
        payload: dict[str, object] = {
            "namespace": request.namespace,
            "name": request.name,
        }
        mode = _MODE_TO_HTTP.get(request.mode)
        if mode:
            payload["mode"] = mode
        if request.HasField("description"):
            payload["description"] = request.description
        if request.tags:
            payload["tags"] = list(request.tags)
        for name in ("sample_data", "schema_text", "provider", "model"):
            if request.HasField(name):
                payload[name] = getattr(request, name)
        body = self._call(
            context, "Create", "POST", _PREFIX + "/create", _SLOW, payload
        )
        return self._obj(ontology_pb2.LoadResult(), body)

    def Search(self, request, context):
        params: dict[str, object] = {"q": request.q}
        if request.HasField("entity_type"):
            params["entity_type"] = request.entity_type
        if request.limit:
            params["limit"] = request.limit
        body = self._call(
            context,
            "Search",
            "GET",
            _PREFIX + "/search" + query_string(params),
            _WRITE,
        )
        return self._rows(ontology_pb2.SearchOntologyResponse(), "hits", body)

    def GetGraph(self, request, context):
        body = self._call(
            context,
            "GetGraph",
            "GET",
            _PREFIX + "/graph" + query_string({"uri": request.uri}),
            _HEAVY,
        )
        graph = ontology_pb2.OntologyGraph()
        if not isinstance(body, dict):
            return graph
        graph.uri = str(body.get("uri") or "")
        for raw in body.get("nodes") or []:
            if not isinstance(raw, dict):
                continue
            item = graph.nodes.add()
            item.entity_type = str(raw.get("entity_type") or "")
            item.node.CopyFrom(node_from_http(raw))
        for raw in body.get("edges") or []:
            if isinstance(raw, dict):
                graph.edges.add().CopyFrom(edge_from_http(raw))
        return graph

    def GetEntity(self, request, context):
        body = self._call(
            context,
            "GetEntity",
            "GET",
            f"{_PREFIX}/entity/{quote_iri(request.entity_uri)}",
            _PAGE,
        )
        return self._obj(ontology_pb2.EntityDetail(), body)

    def ListSkosSchemes(self, request, context):
        body = self._call(
            context, "ListSkosSchemes", "GET", _PREFIX + "/skos/schemes", _PAGE
        )
        return self._rows(ontology_pb2.ListSkosSchemesResponse(), "schemes", body)

    def SearchSkos(self, request, context):
        payload: dict[str, object] = {"query": request.query}
        if request.HasField("scheme_uri"):
            payload["scheme_uri"] = request.scheme_uri
        body = self._call(
            context,
            "SearchSkos",
            "POST",
            _PREFIX + "/skos/search",
            _WRITE,
            payload,
        )
        return self._rows(ontology_pb2.SearchOntologyResponse(), "hits", body)

    def GetSkosConcept(self, request, context):
        body = self._call(
            context,
            "GetSkosConcept",
            "GET",
            f"{_PREFIX}/skos/concept/{quote_iri(request.concept_uri)}",
            _PAGE,
        )
        return self._obj(ontology_pb2.SkosConcept(), body)

    def ListAlignments(self, request, context):
        params = {}
        if request.HasField("uri"):
            params["uri"] = request.uri
        body = self._call(
            context,
            "ListAlignments",
            "GET",
            _PREFIX + "/alignments" + query_string(params),
            _PAGE,
        )
        return self._rows(ontology_pb2.ListAlignmentsResponse(), "alignments", body)

    def UpsertAlignment(self, request, context):
        payload: dict[str, object] = {
            "source_uri": request.source_uri,
            "target_uri": request.target_uri,
        }
        relation = _RELATION_TO_HTTP.get(request.relation)
        if relation:
            payload["relation"] = relation
        if request.HasField("source_label"):
            payload["source_label"] = request.source_label
        if request.HasField("target_label"):
            payload["target_label"] = request.target_label
        if request.HasField("confidence"):
            payload["confidence"] = request.confidence
        for name in ("provenance", "source", "reviewer"):
            if request.HasField(name):
                payload[name] = getattr(request, name)
        body = self._call(
            context,
            "UpsertAlignment",
            "POST",
            _PREFIX + "/alignments",
            _PAGE,
            payload,
        )
        return self._obj(ontology_pb2.OntologyAlignment(), body)

    def DeleteAlignment(self, request, context):
        body = self._call(
            context,
            "DeleteAlignment",
            "DELETE",
            _PREFIX + "/alignments" + query_string({"id": request.id}),
            _PAGE,
        )
        return self._obj(ontology_pb2.DeleteAlignmentResponse(), body)

    def SuggestAlignments(self, request, context):
        payload: dict[str, object] = {}
        if request.HasField("source_ontology_uri"):
            payload["source_ontology_uri"] = request.source_ontology_uri
        if request.HasField("target_ontology_uri"):
            payload["target_ontology_uri"] = request.target_ontology_uri
        if request.HasField("threshold"):
            payload["threshold"] = request.threshold
        if request.limit:
            payload["limit"] = request.limit
        body = self._call(
            context,
            "SuggestAlignments",
            "POST",
            _PREFIX + "/suggest-alignments",
            _HEAVY,
            payload,
        )
        return self._rows(ontology_pb2.SuggestAlignmentsResponse(), "suggestions", body)

    def Health(self, request, context):
        body = self._call(
            context,
            "Health",
            "GET",
            _PREFIX + "/health" + query_string({"uri": request.uri}),
            _HEAVY,
        )
        return self._obj(ontology_pb2.OntologyHealth(), body)

    def GenerateShacl(self, request, context):
        payload = {
            "uri": request.uri,
            "quality_tier": _QUALITY_TO_HTTP.get(request.quality_tier, "strict"),
        }
        body = self._call(
            context,
            "GenerateShacl",
            "POST",
            _PREFIX + "/shacl/generate",
            _HEAVY,
            payload,
        )
        return self._obj(ontology_pb2.ShaclGenerateResponse(), body)

    def ListShaclShapes(self, request, context):
        body = self._call(
            context,
            "ListShaclShapes",
            "GET",
            _PREFIX + "/shacl/shapes" + query_string({"uri": request.uri}),
            _HEAVY,
        )
        return self._obj(ontology_pb2.ShaclShapesResponse(), body)

    def ValidateShacl(self, request_iterator, context):
        # The route stops at SEMANTICA_MAX_SHACL_TIMEOUT. With no peer
        # deadline, wait that plus five seconds so its 200 error still arrives.
        deadline = shacl_deadline(_peer_deadline(context))
        body = self._call(
            context,
            "ValidateShacl",
            "POST",
            _PREFIX + "/shacl/validate",
            deadline,
            _validate_payload(request_iterator),
            timeout=deadline,
        )
        return self._obj(ontology_pb2.ShaclValidationResponse(), body)

    def Remove(self, request, context):
        body = self._call(
            context,
            "Remove",
            "DELETE",
            f"{_PREFIX}/{quote_iri(request.ontology_uri)}",
            _PAGE,
        )
        return self._obj(ontology_pb2.RemoveOntologyResponse(), body)

    def Toggle(self, request, context):
        body = self._call(
            context,
            "Toggle",
            "PATCH",
            f"{_PREFIX}/{quote_iri(request.ontology_uri)}/toggle",
            _PAGE,
        )
        return self._obj(ontology_pb2.ToggleResponse(), body)

    def Refresh(self, request, context):
        # The route fetches source_url. This method only posts the refresh.
        body = self._call(
            context,
            "Refresh",
            "POST",
            f"{_PREFIX}/{quote_iri(request.ontology_uri)}/refresh",
            _SLOW,
        )
        return self._obj(ontology_pb2.RefreshResult(), body)

    def SaveDraft(self, request, context):
        payload: dict[str, object] = {
            "ontology_uri": request.ontology_uri,
            "author": request.author,
            "diff": _diff_json(request.diff),
        }
        if request.HasField("summary"):
            payload["summary"] = request.summary
        if request.HasField("timestamp"):
            payload["timestamp"] = request.timestamp
        body = self._call(
            context, "SaveDraft", "PATCH", _PREFIX + "/draft", _WRITE, payload
        )
        return self._obj(ontology_pb2.Draft(), body)

    def ListDrafts(self, request, context):
        body = self._call(
            context,
            "ListDrafts",
            "GET",
            f"{_PREFIX}/drafts/{quote_iri(request.ontology_uri)}",
            _PAGE,
        )
        return self._rows(ontology_pb2.ListDraftsResponse(), "drafts", body)

    def GetDraft(self, request, context):
        body = self._call(
            context,
            "GetDraft",
            "GET",
            f"{_PREFIX}/draft/{quote_iri(request.draft_id)}",
            _PAGE,
        )
        return self._obj(ontology_pb2.Draft(), body)

    def Propose(self, request, context):
        payload: dict[str, object] = {
            "draft_id": request.draft_id,
            "ontology_uri": request.ontology_uri,
            "summary": request.summary,
        }
        if request.HasField("reviewer"):
            payload["reviewer"] = request.reviewer
        body = self._call(
            context, "Propose", "POST", _PREFIX + "/propose", _WRITE, payload
        )
        return self._obj(ontology_pb2.Proposal(), body)

    def ListProposals(self, request, context):
        params: dict[str, object] = {}
        if request.HasField("ontology_uri"):
            params["ontology_uri"] = request.ontology_uri
        state = _PROPOSAL_TO_HTTP.get(request.state)
        if state:
            params["state"] = state
        body = self._call(
            context,
            "ListProposals",
            "GET",
            _PREFIX + "/proposals" + query_string(params),
            _PAGE,
        )
        return self._rows(ontology_pb2.ListProposalsResponse(), "proposals", body)

    def GetProposal(self, request, context):
        body = self._call(
            context,
            "GetProposal",
            "GET",
            f"{_PREFIX}/proposals/{quote_iri(request.proposal_id)}",
            _PAGE,
        )
        return self._obj(ontology_pb2.Proposal(), body)

    def Approve(self, request, context):
        body = self._call(
            context,
            "Approve",
            "POST",
            f"{_PREFIX}/proposals/{quote_iri(request.proposal_id)}/approve",
            _WRITE,
        )
        return self._obj(ontology_pb2.ApproveProposalResponse(), body)

    def Reject(self, request, context):
        body = self._call(
            context,
            "Reject",
            "POST",
            f"{_PREFIX}/proposals/{quote_iri(request.proposal_id)}/reject",
            _WRITE,
        )
        return self._obj(ontology_pb2.RejectProposalResponse(), body)

    def Publish(self, request, context):
        body = self._call(
            context,
            "Publish",
            "POST",
            f"{_PREFIX}/proposals/{quote_iri(request.proposal_id)}/publish",
            _WRITE,
        )
        return self._obj(ontology_pb2.PublishProposalResponse(), body)

    def Comment(self, request, context):
        payload = {
            "element_uri": request.element_uri,
            "text": request.text,
            "author": request.author,
        }
        body = self._call(
            context,
            "Comment",
            "POST",
            f"{_PREFIX}/proposals/{quote_iri(request.proposal_id)}/comment",
            _WRITE,
            payload,
        )
        return self._obj(ontology_pb2.CommentResponse(), body)

    def ListVersions(self, request, context):
        body = self._call(
            context,
            "ListVersions",
            "GET",
            f"{_PREFIX}/versions/{quote_iri(request.ontology_uri)}",
            _PAGE,
        )
        return self._rows(ontology_pb2.ListVersionsResponse(), "versions", body)

    def CompareVersions(self, request, context):
        payload = {"version1": request.version1, "version2": request.version2}
        body = self._call(
            context,
            "CompareVersions",
            "POST",
            f"{_PREFIX}/versions/{quote_iri(request.ontology_uri)}/compare",
            _WRITE,
            payload,
        )
        return self._obj(ontology_pb2.CompareVersionsResponse(), body)

    def GetEntityAlignments(self, request, context):
        body = self._call(
            context,
            "GetEntityAlignments",
            "GET",
            f"{_PREFIX}/alignments/{quote_iri(request.entity_uri)}",
            _PAGE,
        )
        return self._rows(
            ontology_pb2.GetEntityAlignmentsResponse(), "alignments", body
        )


def build_native_service(api: SemanticaApi | None = None):
    """One Ontology service. Vocabulary is its own module."""
    from signals_engine.types import NativeService

    full_name = ontology_pb2.DESCRIPTOR.services_by_name["Ontology"].full_name
    return NativeService(
        add_to_server=ontology_pb2_grpc.add_OntologyServicer_to_server,
        servicer=OntologyService(api),
        full_name=full_name,
    )
