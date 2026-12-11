"""Markdown read and apply. Apply is the mutation that requires a project."""

from __future__ import annotations

import re
import urllib.parse

import grpc

from semantica.signals.api import SemanticaApi, caller_from_context
from semantica.signals.api_grpc.errors import reject_caller, upstream
from semantica.signals.api_grpc.limits import peer_deadline
from semantica.signals.wire.zndx.semantica.v1 import markdown_pb2, markdown_pb2_grpc

_KIND_PATH = {
    markdown_pb2.MARKDOWN_KIND_CONTEXT_NODE: "context-node",
    markdown_pb2.MARKDOWN_KIND_AGENT_MEMORY: "agent-memory",
}
_KIND_ENUM = {path: kind for kind, path in _KIND_PATH.items()}
_REVISION = re.compile(r"^sha256:[0-9a-f]{64}$")
_APPLY_DEADLINE = 10.0


def _kind_path(context, kind: int) -> str:
    path = _KIND_PATH.get(kind)
    if path is None:
        context.abort(grpc.StatusCode.INVALID_ARGUMENT, "markdown kind is required")
    return path


def _document(body, *, include_changed: bool) -> markdown_pb2.MarkdownDocument:
    if not isinstance(body, dict):
        body = {}
    resource = body.get("resource") if isinstance(body.get("resource"), dict) else {}
    document = markdown_pb2.MarkdownDocument(
        resource=markdown_pb2.MarkdownResource(
            kind=_KIND_ENUM.get(
                str(resource.get("kind") or ""),
                markdown_pb2.MARKDOWN_KIND_UNSPECIFIED,
            ),
            id=str(resource.get("id") or ""),
        ),
        source=str(body.get("source") or ""),
        body=str(body.get("body") or ""),
        revision=str(body.get("revision") or ""),
        editable=bool(body.get("editable", False)),
    )
    if include_changed and "changed" in body:
        document.changed = bool(body["changed"])
    return document


def build_native_service(api=None):
    """One Markdown servicer."""
    from signals_engine.types import NativeService

    client = api or SemanticaApi()

    class Servicer(markdown_pb2_grpc.MarkdownServicer):
        def Read(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers)
            kind = _kind_path(context, request.kind)
            quoted = urllib.parse.quote(request.resource_id, safe="/")
            _status, body = upstream(
                context,
                client,
                "GET",
                f"/api/markdown/{kind}/{quoted}",
                headers=headers,
                timeout=peer_deadline(context, None),
            )
            return _document(body, include_changed=False)

        def Apply(self, request, context):
            headers = caller_from_context(context)
            reject_caller(context, headers, require_project=True)
            if not _REVISION.fullmatch(request.expected_revision or ""):
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    "expected_revision must match sha256 and 64 hex characters",
                )
            kind = _kind_path(context, request.kind)
            quoted = urllib.parse.quote(request.resource_id, safe="/")
            _status, body = upstream(
                context,
                client,
                "PUT",
                f"/api/markdown/{kind}/{quoted}",
                {
                    "markdown": request.markdown,
                    "expected_revision": request.expected_revision,
                },
                headers=headers,
                timeout=peer_deadline(context, _APPLY_DEADLINE),
            )
            return _document(body, include_changed=True)

    full_name = markdown_pb2.DESCRIPTOR.services_by_name["Markdown"].full_name
    return NativeService(
        add_to_server=markdown_pb2_grpc.add_MarkdownServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
