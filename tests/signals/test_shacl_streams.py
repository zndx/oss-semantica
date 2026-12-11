"""SHACL RPCs and the client-stream ontology and vocabulary uploads."""

from __future__ import annotations

import json
import urllib.request

import pytest

pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from semantica.signals.api import HttpError, SemanticaApi  # noqa: E402
from semantica.signals.api_grpc.limits import reset_heavy_slots  # noqa: E402
from semantica.signals.api_grpc.services.ontology import OntologyService  # noqa: E402
from semantica.signals.api_grpc.services.vocabulary import (  # noqa: E402
    VocabularyService,
)
from semantica.signals.wire.zndx.semantica.v1 import (  # noqa: E402
    ontology_pb2,
    vocabulary_pb2,
)

_MIB = 1024 * 1024


class _Abort(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.grpc_code = code
        self.details = details


class _Context:
    def __init__(self, metadata=(), remaining=None):
        self._metadata = metadata
        self._remaining = remaining

    def invocation_metadata(self):
        return self._metadata

    def abort(self, code, details):
        raise _Abort(code, details)

    def time_remaining(self):
        return self._remaining


def _project():
    return _Context([("x-signals-project", "hermes"), ("x-signals-agent", "overwatch")])


class _Api:
    def __init__(self, status=200, body=None, exc=None):
        self.status = status
        self.body = body
        self.exc = exc
        self.calls = []

    def call(self, method, path, payload=None, timeout=None, headers=None, body=None):
        self.calls.append(
            {
                "method": method,
                "path": path,
                "payload": payload,
                "timeout": timeout,
                "headers": headers,
                "body": body,
            }
        )
        if self.exc is not None:
            raise self.exc
        return self.status, self.body


def _forbid_urlopen(monkeypatch):
    def urlopen(*_args, **_kwargs):
        raise AssertionError("servicer fetched the url")

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)


def _preview_body():
    return {
        "uri": "http://example.org/onto",
        "name": "Onto",
        "description": "d",
        "namespace": "http://example.org/onto",
        "version": "1.0",
        "license": "CC0",
        "format": "turtle",
        "estimated_triples": 4,
        "source_url": "http://example.com/o.ttl",
    }


def _load_body():
    return {
        "status": "success",
        "uri": "http://example.org/onto",
        "name": "Onto",
        "nodes_added": 3,
        "edges_added": 2,
        "format": "turtle",
    }


def _shacl_ok():
    return {
        "uri": "http://example.org/onto",
        "conforms": True,
        "status": "success",
        "message": "Graph conforms to SHACL shapes.",
        "violations": [],
        "report_text": "ok",
    }


@pytest.mark.parametrize(
    ("status", "detail", "code"),
    [
        (501, "rdflib is not installed.", grpc.StatusCode.UNIMPLEMENTED),
        (
            502,
            "Could not fetch http://example.com/o.ttl: [Errno 111] Connection refused",
            grpc.StatusCode.UNAVAILABLE,
        ),
        (
            413,
            "Remote resource exceeds 67108864 bytes",
            grpc.StatusCode.RESOURCE_EXHAUSTED,
        ),
    ],
)
def test_preview_refuses_a_url_and_is_not_internal(monkeypatch, status, detail, code):
    _forbid_urlopen(monkeypatch)
    api = _Api(exc=HttpError(status, detail))
    service = OntologyService(api)
    with pytest.raises(_Abort) as err:
        service.Preview(
            iter([ontology_pb2.PreviewRequest(url="http://example.com/o.ttl")]),
            _Context(),
        )
    assert err.value.grpc_code == code
    assert err.value.grpc_code != grpc.StatusCode.INTERNAL
    assert detail[:24] in err.value.details
    assert api.calls[0]["method"] == "POST"
    assert api.calls[0]["path"] == "/api/ontology/preview"
    assert api.calls[0]["payload"] == {"url": "http://example.com/o.ttl"}
    assert api.calls[0]["body"] is None
    assert not api.calls[0]["headers"]


def test_preview_inline_rdflib_missing_is_unimplemented(monkeypatch):
    _forbid_urlopen(monkeypatch)
    api = _Api(exc=HttpError(501, "rdflib is not installed."))
    chunk = b"a" * _MIB
    service = OntologyService(api)
    with pytest.raises(_Abort) as err:
        service.Preview(
            iter(
                [
                    ontology_pb2.PreviewRequest(format="turtle"),
                    ontology_pb2.PreviewRequest(content=chunk),
                    ontology_pb2.PreviewRequest(
                        url="http://ignored.example/x.ttl", content=b"b"
                    ),
                ]
            ),
            _Context([("x-signals-project", "hermes")]),
        )
    assert err.value.grpc_code == grpc.StatusCode.UNIMPLEMENTED
    assert err.value.grpc_code != grpc.StatusCode.INTERNAL
    posted = api.calls[0]["payload"]
    assert posted["content"] == (chunk + b"b").decode()
    assert posted["format"] == "turtle"
    assert "url" not in posted
    assert api.calls[0]["headers"]["x-signals-project"] == "hermes"
    assert api.calls[0]["timeout"] == 120.0


def test_preview_empty_document_is_invalid_argument():
    api = _Api(exc=HttpError(422, "Provide either url or content."))
    service = OntologyService(api)
    with pytest.raises(_Abort) as err:
        service.Preview(iter([ontology_pb2.PreviewRequest()]), _Context())
    assert err.value.grpc_code == grpc.StatusCode.INVALID_ARGUMENT
    assert api.calls[0]["payload"] == {}


def test_preview_fills_the_route_object():
    api = _Api(body=_preview_body())
    response = OntologyService(api).Preview(
        iter(
            [
                ontology_pb2.PreviewRequest(
                    url="http://example.com/o.ttl", format="turtle"
                )
            ]
        ),
        _Context(),
    )
    assert response.uri == "http://example.org/onto"
    assert response.name == "Onto"
    assert response.description == "d"
    assert response.estimated_triples == 4
    assert response.source_url == "http://example.com/o.ttl"


@pytest.mark.parametrize(
    ("status", "detail", "code"),
    [
        (501, "rdflib is not installed.", grpc.StatusCode.UNIMPLEMENTED),
        (
            502,
            "Could not fetch http://example.com/o.ttl: [Errno 111] Connection refused",
            grpc.StatusCode.UNAVAILABLE,
        ),
        (
            413,
            "Remote resource exceeds 67108864 bytes",
            grpc.StatusCode.RESOURCE_EXHAUSTED,
        ),
    ],
)
def test_load_refuses_a_url_and_is_not_internal(monkeypatch, status, detail, code):
    _forbid_urlopen(monkeypatch)
    api = _Api(exc=HttpError(status, detail))
    service = OntologyService(api)
    with pytest.raises(_Abort) as err:
        service.Load(
            iter(
                [
                    ontology_pb2.LoadOntologyRequest(
                        url="http://example.com/o.ttl",
                        format="turtle",
                        name="Onto",
                        description="d",
                        tags=["a", "b"],
                    )
                ]
            ),
            _project(),
        )
    assert err.value.grpc_code == code
    assert err.value.grpc_code != grpc.StatusCode.INTERNAL
    assert api.calls[0]["path"] == "/api/ontology/load"
    assert api.calls[0]["payload"] == {
        "url": "http://example.com/o.ttl",
        "format": "turtle",
        "name": "Onto",
        "description": "d",
        "tags": ["a", "b"],
    }
    assert api.calls[0]["headers"]["x-signals-project"] == "hermes"
    assert api.calls[0]["timeout"] == 120.0


def test_load_inline_rdflib_missing_is_unimplemented():
    api = _Api(exc=HttpError(501, "rdflib is not installed."))
    service = OntologyService(api)
    with pytest.raises(_Abort) as err:
        service.Load(
            iter(
                [
                    ontology_pb2.LoadOntologyRequest(format="xml", name="Onto"),
                    ontology_pb2.LoadOntologyRequest(content=b"<rdf"),
                    ontology_pb2.LoadOntologyRequest(content=b"/>"),
                ]
            ),
            _project(),
        )
    assert err.value.grpc_code == grpc.StatusCode.UNIMPLEMENTED
    assert err.value.grpc_code != grpc.StatusCode.INTERNAL
    assert api.calls[0]["payload"]["content"] == "<rdf/>"
    assert "url" not in api.calls[0]["payload"]


def test_load_requires_a_project_and_does_not_read_the_stream():
    api = _Api(body=_load_body())
    seen = {"n": 0}

    def messages():
        seen["n"] += 1
        yield ontology_pb2.LoadOntologyRequest(url="http://example.com/o.ttl")

    service = OntologyService(api)
    with pytest.raises(_Abort) as err:
        service.Load(messages(), _Context())
    assert err.value.grpc_code == grpc.StatusCode.INVALID_ARGUMENT
    assert api.calls == []
    assert seen["n"] == 0


def test_load_fills_the_route_object():
    api = _Api(body=_load_body())
    response = OntologyService(api).Load(
        iter([ontology_pb2.LoadOntologyRequest(content=b"@prefix : <urn:x> .")]),
        _project(),
    )
    assert response.status == "success"
    assert response.uri == "http://example.org/onto"
    assert response.nodes_added == 3
    assert response.edges_added == 2


def test_load_empty_document_is_invalid_argument():
    api = _Api(exc=HttpError(422, "Provide either url or content."))
    with pytest.raises(_Abort) as err:
        OntologyService(api).Load(
            iter([ontology_pb2.LoadOntologyRequest()]), _project()
        )
    assert err.value.grpc_code == grpc.StatusCode.INVALID_ARGUMENT


def test_validate_joins_turtle_and_stays_ok_on_http_200_error():
    api = _Api(
        body={
            "uri": "http://example.org/onto",
            "conforms": False,
            "status": "error",
            "message": "SHACL Turtle size exceeds the cap",
            "violations": [],
        }
    )
    chunk = b"@prefix sh: <http://www.w3.org/ns/shacl#> .\n"
    response = OntologyService(api).ValidateShacl(
        iter(
            [
                ontology_pb2.ValidateShaclRequest(uri="http://example.org/onto"),
                ontology_pb2.ValidateShaclRequest(shacl_turtle=chunk),
                ontology_pb2.ValidateShaclRequest(
                    shacl_turtle=b"sh:NodeShape a sh:NodeShape ."
                ),
            ]
        ),
        _Context([("x-signals-agent", "overwatch")]),
    )
    assert response.status == ontology_pb2.SHACL_STATUS_ERROR
    assert response.conforms is False
    assert response.message.startswith("SHACL Turtle size")
    posted = api.calls[0]
    assert posted["path"] == "/api/ontology/shacl/validate"
    assert posted["payload"]["uri"] == "http://example.org/onto"
    assert (
        posted["payload"]["shacl_turtle"]
        == (chunk + b"sh:NodeShape a sh:NodeShape .").decode()
    )
    assert posted["headers"]["x-signals-agent"] == "overwatch"
    assert "x-signals-project" not in posted["headers"]


@pytest.mark.parametrize(
    ("status_text", "enum"),
    [
        ("unavailable", ontology_pb2.SHACL_STATUS_UNAVAILABLE),
        ("success", ontology_pb2.SHACL_STATUS_SUCCESS),
    ],
)
def test_validate_http_200_status_stays_ok(status_text, enum):
    body = _shacl_ok()
    body["status"] = status_text
    body["conforms"] = status_text == "success"
    if status_text == "success":
        body["violations"] = [
            {
                "node": "http://ex#a",
                "path": "ex:name",
                "severity": "Violation",
                "message": "missing",
                "focus_node": "http://ex#a",
                "source_shape": "ex:Shape",
            }
        ]
    api = _Api(body=body)
    response = OntologyService(api).ValidateShacl(
        iter(
            [ontology_pb2.ValidateShaclRequest(shacl_turtle=b"@prefix sh: <urn:x> .")]
        ),
        _Context(),
    )
    assert response.status == enum
    if status_text == "success":
        assert response.violations[0].message == "missing"
        assert response.violations[0].source_shape == "ex:Shape"
    assert "uri" not in api.calls[0]["payload"]


def test_validate_only_422_is_invalid_argument():
    api = _Api(exc=HttpError(422, "SHACL Turtle cannot be empty."))
    with pytest.raises(_Abort) as err:
        OntologyService(api).ValidateShacl(
            iter([ontology_pb2.ValidateShaclRequest()]), _Context()
        )
    assert err.value.grpc_code == grpc.StatusCode.INVALID_ARGUMENT
    assert api.calls[0]["payload"] == {"shacl_turtle": ""}


def test_validate_deadline_is_the_env_plus_five_when_the_peer_set_none(monkeypatch):
    monkeypatch.delenv("SEMANTICA_MAX_SHACL_TIMEOUT", raising=False)
    api = _Api(body=_shacl_ok())
    OntologyService(api).ValidateShacl(
        iter(
            [ontology_pb2.ValidateShaclRequest(shacl_turtle=b"@prefix sh: <urn:x> .")]
        ),
        _Context(remaining=None),
    )
    assert api.calls[0]["timeout"] == 20.0
    api.calls.clear()
    monkeypatch.setenv("SEMANTICA_MAX_SHACL_TIMEOUT", "600")
    OntologyService(api).ValidateShacl(
        iter(
            [ontology_pb2.ValidateShaclRequest(shacl_turtle=b"@prefix sh: <urn:x> .")]
        ),
        _Context(),
    )
    assert api.calls[0]["timeout"] == 605.0


def test_unset_grpc_deadline_is_not_posted_to_urlopen(monkeypatch):
    monkeypatch.delenv("SEMANTICA_MAX_SHACL_TIMEOUT", raising=False)
    seen = []

    def urlopen(request, timeout=None):
        seen.append(timeout)
        return _Response(json.dumps(_shacl_ok()).encode())

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    service = OntologyService(SemanticaApi("http://127.0.0.1:9"))
    messages = [
        ontology_pb2.ValidateShaclRequest(shacl_turtle=b"@prefix sh: <urn:x> .")
    ]
    sentinel = 9.223372035057801e18
    service.ValidateShacl(messages, _Context(remaining=sentinel))
    assert seen[0] == 20.0
    assert seen[0] != sentinel
    service.ValidateShacl(messages, _Context(remaining=12.0))
    assert seen[1] == 12.0


def test_validate_peer_deadline_is_not_shrunk_or_capped():
    api = _Api(body=_shacl_ok())
    OntologyService(api).ValidateShacl(
        iter(
            [ontology_pb2.ValidateShaclRequest(shacl_turtle=b"@prefix sh: <urn:x> .")]
        ),
        _Context(remaining=12.0),
    )
    assert api.calls[0]["timeout"] == 12.0
    api.calls.clear()
    OntologyService(api).ValidateShacl(
        iter(
            [ontology_pb2.ValidateShaclRequest(shacl_turtle=b"@prefix sh: <urn:x> .")]
        ),
        _Context(remaining=1000.0),
    )
    assert api.calls[0]["timeout"] == 1000.0


def test_validate_does_not_take_the_heavy_slot_itself():
    reset_heavy_slots()
    api = _Api(body=_shacl_ok())
    service = OntologyService(api)
    response = None
    for _ in range(5):
        response = service.ValidateShacl(
            [ontology_pb2.ValidateShaclRequest(shacl_turtle=b"@prefix sh: <urn:x> .")],
            _Context(),
        )
        assert response.status == ontology_pb2.SHACL_STATUS_SUCCESS
    assert not hasattr(response, "__next__")


def test_generate_defaults_to_strict_and_maps_413():
    api = _Api(
        body={
            "uri": "http://example.org/onto",
            "shacl_turtle": "@prefix sh: <urn:x> .",
            "shape_count": 2,
            "generated_at": "t0",
        }
    )
    response = OntologyService(api).GenerateShacl(
        ontology_pb2.GenerateShaclRequest(uri="http://example.org/onto"),
        _Context([("x-signals-project", "hermes")]),
    )
    assert response.shape_count == 2
    assert response.shacl_turtle.startswith("@prefix")
    assert api.calls[0]["payload"] == {
        "uri": "http://example.org/onto",
        "quality_tier": "strict",
    }
    assert api.calls[0]["path"] == "/api/ontology/shacl/generate"
    assert api.calls[0]["timeout"] == 60.0
    assert api.calls[0]["headers"]["x-signals-project"] == "hermes"

    api.calls.clear()
    OntologyService(api).GenerateShacl(
        ontology_pb2.GenerateShaclRequest(
            uri="http://example.org/onto",
            quality_tier=ontology_pb2.SHACL_QUALITY_STANDARD,
        ),
        _Context(),
    )
    assert api.calls[0]["payload"]["quality_tier"] == "standard"
    assert not api.calls[0]["headers"]

    refused = _Api(exc=HttpError(413, "analysis graph exceeds the cap"))
    with pytest.raises(_Abort) as err:
        OntologyService(refused).GenerateShacl(
            ontology_pb2.GenerateShaclRequest(uri="http://example.org/onto"),
            _Context(),
        )
    assert err.value.grpc_code == grpc.StatusCode.RESOURCE_EXHAUSTED


def test_list_shapes_is_a_get_and_maps_413():
    api = _Api(
        body={
            "uri": "http://example.org/onto",
            "shapes": [
                {
                    "id": "ex:Shape",
                    "target_class": "ex:Person",
                    "constraint_count": 1,
                    "constraints": ["sh:minCount"],
                    "violation_count": 0,
                }
            ],
            "shacl_turtle": "@prefix sh: <urn:x> .",
            "generated_at": "t0",
        }
    )
    response = OntologyService(api).ListShaclShapes(
        ontology_pb2.ListShaclShapesRequest(uri="http://example.org/onto"),
        _Context(),
    )
    assert response.shapes[0].id == "ex:Shape"
    assert list(response.shapes[0].constraints) == ["sh:minCount"]
    assert api.calls[0]["method"] == "GET"
    assert (
        api.calls[0]["path"]
        == "/api/ontology/shacl/shapes?uri=http%3A%2F%2Fexample.org%2Fonto"
    )
    assert api.calls[0]["payload"] is None
    assert api.calls[0]["timeout"] == 60.0

    refused = _Api(exc=HttpError(413, "analysis graph exceeds the cap"))
    with pytest.raises(_Abort) as err:
        OntologyService(refused).ListShaclShapes(
            ontology_pb2.ListShaclShapesRequest(uri="http://example.org/onto"),
            _Context(),
        )
    assert err.value.grpc_code == grpc.StatusCode.RESOURCE_EXHAUSTED


def _parts(raw: bytes, content_type: str) -> dict[str, tuple[str, bytes]]:
    marker = "boundary="
    boundary = content_type.split(marker, 1)[1].strip()
    found = {}
    for part in raw.split(b"--" + boundary.encode()):
        if b"Content-Disposition" not in part:
            continue
        header, _, data = part.partition(b"\r\n\r\n")
        text = header.decode()
        name = text.split('name="', 1)[1].split('"', 1)[0]
        filename = ""
        if 'filename="' in text:
            filename = text.split('filename="', 1)[1].split('"', 1)[0]
        found[name] = (filename, data.removesuffix(b"\r\n"))
    return found


def test_import_posts_one_multipart_body():
    api = _Api(
        body={
            "status": "success",
            "filename": "vocab.ttl",
            "nodes_added": 4,
            "edges_added": 1,
            "format": "turtle",
        }
    )
    response = VocabularyService(api).Import(
        iter(
            [
                vocabulary_pb2.VocabularyImportRequest(
                    filename="vocab.ttl", format="turtle"
                ),
                vocabulary_pb2.VocabularyImportRequest(
                    content=b"@prefix skos: <urn:skos> ."
                ),
                vocabulary_pb2.VocabularyImportRequest(content=b"\n"),
            ]
        ),
        _project(),
    )
    assert response.status == "success"
    assert response.filename == "vocab.ttl"
    assert response.nodes_added == 4
    assert response.edges_added == 1
    assert response.format == "turtle"
    call = api.calls[0]
    assert call["method"] == "POST"
    assert call["path"] == "/api/vocabulary/import"
    assert call["payload"] is None
    assert call["timeout"] == 120.0
    assert call["headers"]["x-signals-project"] == "hermes"
    assert call["headers"]["Content-Type"].startswith("multipart/form-data; boundary=")
    parts = _parts(call["body"], call["headers"]["Content-Type"])
    assert parts["file"] == ("vocab.ttl", b"@prefix skos: <urn:skos> .\n")
    assert parts["format"][1] == b"turtle"


@pytest.mark.parametrize("fmt", ["xml", "json-ld"])
def test_import_forwards_xml_and_jsonld(fmt):
    api = _Api(
        body={
            "status": "success",
            "filename": "vocab.bin",
            "nodes_added": 0,
            "edges_added": 0,
            "format": fmt,
        }
    )
    VocabularyService(api).Import(
        iter(
            [
                vocabulary_pb2.VocabularyImportRequest(
                    filename="scheme." + fmt, format=fmt
                ),
                vocabulary_pb2.VocabularyImportRequest(content=b"[]"),
            ]
        ),
        _project(),
    )
    parts = _parts(api.calls[0]["body"], api.calls[0]["headers"]["Content-Type"])
    assert parts["format"][1] == fmt.encode()
    assert parts["file"][0].endswith(fmt)


def test_import_empty_format_is_turtle_and_gets_a_filename():
    api = _Api(
        body={
            "status": "success",
            "filename": "vocabulary.ttl",
            "nodes_added": 1,
            "edges_added": 0,
            "format": "turtle",
        }
    )
    VocabularyService(api).Import(
        iter(
            [vocabulary_pb2.VocabularyImportRequest(content=b"@prefix skos: <urn:x> .")]
        ),
        _project(),
    )
    parts = _parts(api.calls[0]["body"], api.calls[0]["headers"]["Content-Type"])
    assert parts["file"][0] == "vocabulary.ttl"
    assert parts["format"][1] == b"turtle"


def test_import_requires_a_project_and_does_not_read_the_stream():
    api = _Api(body={})
    seen = {"n": 0}

    def messages():
        seen["n"] += 1
        yield vocabulary_pb2.VocabularyImportRequest(filename="vocab.ttl")

    with pytest.raises(_Abort) as err:
        VocabularyService(api).Import(messages(), _Context())
    assert err.value.grpc_code == grpc.StatusCode.INVALID_ARGUMENT
    assert api.calls == []
    assert seen["n"] == 0


@pytest.mark.parametrize(
    ("status", "code"),
    [
        (422, grpc.StatusCode.INVALID_ARGUMENT),
        (413, grpc.StatusCode.RESOURCE_EXHAUSTED),
    ],
)
def test_import_maps_422_and_413(status, code):
    api = _Api(exc=HttpError(status, "nope"))
    with pytest.raises(_Abort) as err:
        VocabularyService(api).Import(
            iter(
                [
                    vocabulary_pb2.VocabularyImportRequest(
                        filename="notes.exe", format="turtle", content=b"x"
                    )
                ]
            ),
            _project(),
        )
    assert err.value.grpc_code == code
    assert api.calls[0]["body"] is not None


class _Response:
    def __init__(self, payload: bytes) -> None:
        self.status = 200
        self._payload = payload

    def read(self) -> bytes:
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


def test_call_posts_multipart_bytes_without_a_second_client(monkeypatch):
    seen = []

    def urlopen(request, timeout=None):
        seen.append((request, timeout))
        return _Response(
            b'{"status":"success","filename":"vocab.ttl","nodes_added":1,'
            b'"edges_added":0,"format":"turtle"}'
        )

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    service = VocabularyService(SemanticaApi("http://127.0.0.1:9"))
    response = service.Import(
        iter(
            [
                vocabulary_pb2.VocabularyImportRequest(
                    filename="vocab.ttl",
                    format="turtle",
                    content=b"@prefix skos: <urn:x> .",
                )
            ]
        ),
        _project(),
    )
    assert response.nodes_added == 1
    request, timeout = seen[0]
    assert len(seen) == 1
    assert request.full_url == "http://127.0.0.1:9/api/vocabulary/import"
    assert timeout == 120.0
    headers = {key.lower(): value for key, value in request.header_items()}
    assert headers["content-type"].startswith("multipart/form-data; boundary=")
    assert "application/json" not in headers["content-type"]
    assert b'filename="vocab.ttl"' in request.data
    assert b"@prefix skos: <urn:x> ." in request.data
