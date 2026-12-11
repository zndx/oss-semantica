"""``zndx.semantica.v1.Vocabulary`` RPCs.

The three reads do not require ``x-signals-project``. Import does. The
upload is one multipart body so the route keeps its extension allowlist
and byte cap.
"""

from __future__ import annotations

import uuid

from semantica.signals.api import SemanticaApi
from semantica.signals.api_grpc.messages import fill, json_list
from semantica.signals.api_grpc.upstream import (
    CallerRejected,
    call_upstream,
    caller_headers,
    query_string,
)
from semantica.signals.wire.zndx.semantica.v1 import vocabulary_pb2, vocabulary_pb2_grpc

_SERVICE = "zndx.semantica.v1.Vocabulary"
_PREFIX = "/api/vocabulary"
_PAGE = 10.0
_UPLOAD = 120.0
_FORMAT_NAMES = {
    "turtle": "vocabulary.ttl",
    "xml": "vocabulary.xml",
    "json-ld": "vocabulary.jsonld",
}


def _import_parts(messages) -> tuple[str, str, bytes]:
    filename = ""
    fmt = "turtle"
    chunks: list[bytes] = []
    first = True
    for message in messages:
        if first:
            if message.HasField("filename"):
                filename = message.filename
            # Empty must stay turtle. A filename suffix must not pick another parser.
            fmt = (message.format or "").strip() or "turtle"
            first = False
        if message.content:
            chunks.append(message.content)
    return filename, fmt, b"".join(chunks)


def _safe_filename(filename: str, fmt: str) -> str:
    # A quote or newline would split the disposition line and drop the extension.
    cleaned = (
        filename.replace("\\", "/")
        .split("/")[-1]
        .replace('"', "")
        .replace("\r", "")
        .replace("\n", "")
        .strip()
    )
    if not cleaned:
        return _FORMAT_NAMES.get(fmt, "vocabulary.ttl")
    return cleaned


def _multipart(filename: str, content: bytes, fmt: str) -> tuple[bytes, str]:
    # A file part, not the text field: the route allowlist runs only on the name.
    safe = _safe_filename(filename, fmt)
    boundary = "semantica" + uuid.uuid4().hex
    while boundary.encode() in content:
        boundary = "semantica" + uuid.uuid4().hex
    head = (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{safe}"\r\n'
        "Content-Type: application/octet-stream\r\n"
        "\r\n"
    ).encode()
    form = (
        f"\r\n--{boundary}\r\n"
        'Content-Disposition: form-data; name="format"\r\n'
        "\r\n"
    ).encode()
    tail = f"\r\n--{boundary}--\r\n".encode()
    return head + content + form + fmt.encode() + tail, (
        f"multipart/form-data; boundary={boundary}"
    )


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

    def Import(self, request_iterator, context):
        # A missing project is INVALID_ARGUMENT and must not read or post the upload.
        try:
            caller_headers(context, require_project=True)
        except CallerRejected:
            call_upstream(
                self.api,
                context,
                method="POST",
                path=_PREFIX + "/import",
                payload=None,
                cap=_UPLOAD,
                service=_SERVICE,
                rpc="Import",
                require_project=True,
            )
            return vocabulary_pb2.VocabularyImportResponse()
        filename, fmt, content = _import_parts(request_iterator)
        raw, content_type = _multipart(filename, content, fmt)
        _status, body = call_upstream(
            self.api,
            context,
            method="POST",
            path=_PREFIX + "/import",
            payload=None,
            cap=_UPLOAD,
            service=_SERVICE,
            rpc="Import",
            require_project=True,
            body=raw,
            content_type=content_type,
        )
        if not isinstance(body, dict):
            raise TypeError(f"expected a JSON object, got {type(body).__name__}")
        return fill(vocabulary_pb2.VocabularyImportResponse(), body)


def build_native_service(api: SemanticaApi | None = None):
    """One Vocabulary service. Ontology does not register this name."""
    from signals_engine.types import NativeService

    full_name = vocabulary_pb2.DESCRIPTOR.services_by_name["Vocabulary"].full_name
    return NativeService(
        add_to_server=vocabulary_pb2_grpc.add_VocabularyServicer_to_server,
        servicer=VocabularyService(api),
        full_name=full_name,
    )
