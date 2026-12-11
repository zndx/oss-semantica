"""Registrar, error mapping, policy hook, and the heavy-class slot."""

from __future__ import annotations

import logging
import threading
import types
import urllib.error
from pathlib import Path

import pytest

# Skip before importing grpc so a core run without the signals extra collects.
pytest.importorskip("signals_engine")
grpc = pytest.importorskip("grpc")

from semantica.signals.api import HttpError  # noqa: E402
from semantica.signals.api_grpc.errors import (  # noqa: E402
    grpc_code,
    map_upstream,
    may_retry,
)
from semantica.signals.api_grpc.limits import reset_heavy_slots  # noqa: E402
from semantica.signals.api_grpc.metrics import (  # noqa: E402
    reset_metrics,
    resource_exhausted_total,
)
from semantica.signals.api_grpc.policy import PolicyHook  # noqa: E402
from semantica.signals.api_grpc.registry import (  # noqa: E402
    guard_servicer,
    semantica_api,
)
from semantica.signals.host import (  # noqa: E402
    lattice_native,
    peer_identity,
    serve_lattice,
)

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    ("http_status", "code"),
    [
        (200, grpc.StatusCode.OK),
        (201, grpc.StatusCode.OK),
        (204, grpc.StatusCode.OK),
        (207, grpc.StatusCode.OK),
        (400, grpc.StatusCode.INVALID_ARGUMENT),
        (401, grpc.StatusCode.UNAUTHENTICATED),
        (403, grpc.StatusCode.PERMISSION_DENIED),
        (404, grpc.StatusCode.NOT_FOUND),
        (409, grpc.StatusCode.ABORTED),
        (413, grpc.StatusCode.RESOURCE_EXHAUSTED),
        (422, grpc.StatusCode.INVALID_ARGUMENT),
        (500, grpc.StatusCode.INTERNAL),
        (501, grpc.StatusCode.UNIMPLEMENTED),
        (502, grpc.StatusCode.UNAVAILABLE),
        (503, grpc.StatusCode.UNAVAILABLE),
    ],
)
def test_http_status_maps_to_the_grpc_code(http_status, code):
    assert grpc_code(http_status) == code
    if http_status >= 400:
        mapped = map_upstream(HttpError(http_status, "rdflib is not installed."))
        assert mapped.code == code
        assert mapped.http_status == http_status
        assert mapped.message == "rdflib is not installed."


def test_connection_refusal_reset_and_timeout_map_without_an_http_status():
    refused = map_upstream(
        urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    )
    reset = map_upstream(urllib.error.URLError(ConnectionResetError(104, "reset")))
    timed = map_upstream(TimeoutError("timed out"))
    assert refused.code == grpc.StatusCode.UNAVAILABLE
    assert reset.code == grpc.StatusCode.UNAVAILABLE
    assert timed.code == grpc.StatusCode.DEADLINE_EXCEEDED
    assert refused.http_status is None


def test_status_message_compacts_a_detail_object_and_truncates():
    mapped = map_upstream(HttpError(409, {"revision": 3}))
    assert mapped.code == grpc.StatusCode.ABORTED
    assert mapped.message == '{"revision":3}'
    huge = map_upstream(HttpError(400, "x" * 5000))
    assert len(huge.message) == 1024


def test_writes_are_not_retried_and_a_refused_get_may_be():
    refused = urllib.error.URLError(ConnectionRefusedError(111, "refused"))
    for method in ("POST", "PATCH", "PUT", "DELETE"):
        assert may_retry(method, refused) is False
    assert may_retry("GET", refused) is True
    assert may_retry("GET", HttpError(502, "Could not fetch")) is False
    assert may_retry("GET", TimeoutError("timed out")) is False


class _Abort(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self.grpc_code = code
        self.details = details


class _Context:
    def __init__(self, metadata=()):
        self._metadata = metadata

    def invocation_metadata(self):
        return self._metadata

    def abort(self, code, details):
        raise _Abort(code, details)


class _Api:
    def __init__(self):
        self.calls = []

    def fetch(self, request):
        self.calls.append(request)
        return "body"


class _Servicer:
    def __init__(self, api):
        self.api = api

    def GetNode(self, request, context):
        return self.api.fetch(request)

    def ValidateShacl(self, request, context):
        return self.api.fetch(request)

    def ExportDistances(self, request, context):
        return self.api.fetch(request)


class _Native:
    def __init__(self, servicer):
        self.add_to_server = lambda *args: None
        self.servicer = servicer
        self.full_name = "zndx.semantica.v1.Graph"


def _patch_discovery(
    monkeypatch, builder, module_name="semantica.signals.api_grpc.services.graph"
):
    info = types.SimpleNamespace(name=module_name, ispkg=False)
    monkeypatch.setattr(
        "semantica.signals.api_grpc.registry.iter_modules",
        lambda path, prefix="": [info],
    )
    monkeypatch.setattr(
        "semantica.signals.api_grpc.registry.import_module",
        lambda name: types.SimpleNamespace(build_native_service=builder),
    )


def test_policy_hook_deny_does_not_call_http(monkeypatch):
    api = _Api()
    native = _Native(_Servicer(api))
    _patch_discovery(monkeypatch, lambda: native)

    class Deny(PolicyHook):
        def allow(self, project, agent, full_method):
            assert project == "hermes"
            assert agent == "overwatch"
            assert full_method == "zndx.semantica.v1.Graph/GetNode"
            return False

    registered = semantica_api(Deny())
    context = _Context(
        [("X-Signals-Project", "hermes"), ("x-signals-agent", "overwatch")]
    )
    with pytest.raises(_Abort) as err:
        registered[0].servicer.GetNode("request", context)

    assert err.value.grpc_code == grpc.StatusCode.PERMISSION_DENIED
    assert api.calls == []


def test_policy_hook_allow_calls_http(monkeypatch):
    api = _Api()
    native = _Native(_Servicer(api))
    _patch_discovery(monkeypatch, lambda: native)

    registered = semantica_api(PolicyHook())
    assert registered[0].servicer.GetNode("request", _Context()) == "body"
    assert api.calls == ["request"]


def test_registrar_appends_one_value_and_skips_a_broken_import(monkeypatch, caplog):
    pair = (object(), object())
    _patch_discovery(monkeypatch, lambda: pair)
    assert semantica_api() == (pair,)

    def boom(name):
        raise ImportError("stub exploded")

    _patch_discovery(
        monkeypatch,
        boom,
        module_name="semantica.signals.api_grpc.services.broken",
    )
    monkeypatch.setattr("semantica.signals.api_grpc.registry.import_module", boom)
    with caplog.at_level(logging.ERROR):
        assert semantica_api() == ()
    assert "broken" in caplog.text


def test_empty_services_package_discovers_nothing(monkeypatch):
    # Family modules now live in the package. Emptiness is the iterator.
    monkeypatch.setattr(
        "semantica.signals.api_grpc.registry.iter_modules",
        lambda path, prefix="": [],
    )
    assert semantica_api() == ()


def test_each_landed_module_is_one_service():
    found = semantica_api()
    names = sorted(service.full_name for service in found)
    assert names == [
        "zndx.semantica.v1.Analytics",
        "zndx.semantica.v1.Annotations",
        "zndx.semantica.v1.Decisions",
        "zndx.semantica.v1.Enrichment",
        "zndx.semantica.v1.Graph",
        "zndx.semantica.v1.Graph",
        "zndx.semantica.v1.Markdown",
        "zndx.semantica.v1.Memories",
        "zndx.semantica.v1.Ontology",
        "zndx.semantica.v1.Provenance",
        "zndx.semantica.v1.Sparql",
        "zndx.semantica.v1.Temporal",
        "zndx.semantica.v1.Transfer",
        "zndx.semantica.v1.Vocabulary",
    ]
    assert names.count("zndx.semantica.v1.Decisions") == 1
    for service in found:
        assert not isinstance(service, (list, tuple))


def test_fifth_heavy_call_is_exhausted_and_other_methods_are_not():
    reset_heavy_slots()
    reset_metrics()
    api = _Api()
    release = threading.Event()
    entered = threading.Event()
    lock = threading.Lock()
    holders = {"n": 0}

    class Servicer(_Servicer):
        def ValidateShacl(self, request, context):
            with lock:
                holders["n"] += 1
                if holders["n"] == 4:
                    entered.set()
            self.api.fetch(request)
            assert release.wait(timeout=2)
            return "ok"

    wrapped = guard_servicer(Servicer(api), PolicyHook(), "zndx.semantica.v1.Ontology")
    errors = []

    def run():
        try:
            wrapped.ValidateShacl(None, _Context())
        except _Abort as exc:
            errors.append(exc.grpc_code)

    threads = [threading.Thread(target=run) for _ in range(4)]
    for thread in threads:
        thread.start()
    try:
        assert entered.wait(timeout=2)
        with pytest.raises(_Abort) as err:
            wrapped.ValidateShacl(None, _Context())
        assert err.value.grpc_code == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert resource_exhausted_total.value(method="ValidateShacl") == 1
        assert wrapped.ExportDistances("distances", _Context()) == "body"
        assert "distances" in api.calls
        assert resource_exhausted_total.value(method="ExportDistances") == 0
    finally:
        release.set()
        for thread in threads:
            thread.join(timeout=2)
        reset_heavy_slots()
        reset_metrics()
    assert errors == []
    assert holders["n"] == 4


def test_server_stream_holds_the_heavy_slot_until_iteration_ends():
    reset_heavy_slots()
    reset_metrics()

    class Servicer:
        def Export(self, request, context):
            def rows():
                yield request
                if request == "boom":
                    raise RuntimeError("mid-stream")
                yield "tail"

            return rows()

        def Dedup(self, request, context):
            return "deduped"

    wrapped = guard_servicer(Servicer(), PolicyHook(), "zndx.semantica.v1.Graph")
    context = _Context()
    live: list = []

    def open_export(request):
        stream = wrapped.Export(request, context)
        live.append(stream)
        return stream

    try:
        assert [wrapped.Dedup(None, context) for _ in range(5)] == ["deduped"] * 5

        held = [open_export(item) for item in (0, 1, 2, 3)]
        with pytest.raises(_Abort) as blocked:
            wrapped.Export("blocked", context)
        assert blocked.value.grpc_code == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert resource_exhausted_total.value(method="Export") == 1

        assert next(held[0]) == 0
        with pytest.raises(_Abort) as still:
            wrapped.Export("still-blocked", context)
        assert still.value.grpc_code == grpc.StatusCode.RESOURCE_EXHAUSTED
        assert resource_exhausted_total.value(method="Export") == 2

        held[0].close()
        opened = open_export("opened")
        assert next(opened) == "opened"

        assert list(held[1]) == [1, "tail"]
        exhausted = open_export("exhausted")
        assert next(exhausted) == "exhausted"

        with pytest.raises(_Abort) as full:
            wrapped.Export("full-again", context)
        assert full.value.grpc_code == grpc.StatusCode.RESOURCE_EXHAUSTED

        opened.close()
        boom = open_export("boom")
        assert next(boom) == "boom"
        with pytest.raises(RuntimeError, match="mid-stream"):
            next(boom)
        recovered = open_export("recovered")
        assert next(recovered) == "recovered"
    finally:
        for stream in live:
            stream.close()
        reset_heavy_slots()
        reset_metrics()


def _clear_lattice_env(monkeypatch):
    for name in (
        "SIGNALS_ENGINE_TARGET",
        "SIGNALS_PEER_CONTRACT",
        "SIGNALS_ATLAS_OL_URL",
        "SIGNALS_ADVERTISE_HOST",
        "SIGNALS_ENGINE_PORT",
        "SIGNALS_ENGINE_BIND",
        "SEMANTICA_PRIMARY_UI",
        "SEMANTICA_HEALTH_URL",
    ):
        monkeypatch.delenv(name, raising=False)


def _advertised(engine) -> list[str]:
    from grpc_reflection.v1alpha.proto_reflection_descriptor_database import (
        ProtoReflectionDescriptorDatabase,
    )
    from signals_engine.client import channel

    target = f"127.0.0.1:{engine.bound_port}"
    import signals_engine

    signals_engine.status(target)
    with channel(target) as opened:
        return list(ProtoReflectionDescriptorDatabase(opened).get_services())


def _serve(native):
    identity = peer_identity(
        port=0,
        bind_host="127.0.0.1",
        advertise_host="127.0.0.1",
        primary_ui="http://127.0.0.1:8070/",
        health_url="",
        repo_root=None,
    )
    return serve_lattice(
        block=False,
        identity=identity,
        announce_to_directory=False,
        native=native,
        contract_path=ROOT / "no-such-peer-contract.json",
    )


def test_lattice_api_zero_keeps_agents_and_advertises_no_semantica_service(monkeypatch):
    _clear_lattice_env(monkeypatch)
    monkeypatch.setenv("SEMANTICA_LATTICE_API", "0")
    import semantica.signals.api_grpc.registry as registry

    def explode(hook=None):
        raise AssertionError("discovery ran")

    monkeypatch.setattr(registry, "semantica_api", explode)
    native = lattice_native()
    assert len(native) == 1
    assert native[0].full_name == "zndx.agent.v1.Agents"
    engine = _serve(native)
    try:
        names = _advertised(engine)
    finally:
        engine.stop()
    assert "zndx.agent.v1.Agents" in names
    assert "zndx.engine.v1.Engine" in names
    assert not any(name.startswith("zndx.semantica.v1") for name in names)


def test_empty_services_directory_does_not_crash_host_startup(monkeypatch):
    _clear_lattice_env(monkeypatch)
    monkeypatch.delenv("SEMANTICA_LATTICE_API", raising=False)
    # Landed modules are a separate test. This one is the empty directory.
    monkeypatch.setattr(
        "semantica.signals.api_grpc.registry.iter_modules",
        lambda path, prefix="": [],
    )
    assert semantica_api() == ()
    native = lattice_native()
    assert len(native) == 1
    assert native[0].full_name == "zndx.agent.v1.Agents"
    engine = _serve(native)
    try:
        names = _advertised(engine)
        assert engine.bound_port
    finally:
        engine.stop()
    assert "zndx.agent.v1.Agents" in names
    assert not any(name.startswith("zndx.semantica.v1") for name in names)


def test_landed_services_advertise_on_startup(monkeypatch):
    _clear_lattice_env(monkeypatch)
    monkeypatch.delenv("SEMANTICA_LATTICE_API", raising=False)
    native = lattice_native()
    assert native[0].full_name == "zndx.agent.v1.Agents"
    assert sorted(item.full_name for item in native[1:]) == [
        "zndx.semantica.v1.Analytics",
        "zndx.semantica.v1.Annotations",
        "zndx.semantica.v1.Decisions",
        "zndx.semantica.v1.Enrichment",
        "zndx.semantica.v1.Graph",
        "zndx.semantica.v1.Graph",
        "zndx.semantica.v1.Markdown",
        "zndx.semantica.v1.Memories",
        "zndx.semantica.v1.Ontology",
        "zndx.semantica.v1.Provenance",
        "zndx.semantica.v1.Sparql",
        "zndx.semantica.v1.Temporal",
        "zndx.semantica.v1.Transfer",
        "zndx.semantica.v1.Vocabulary",
    ]
    engine = _serve(native)
    try:
        names = _advertised(engine)
        assert engine.bound_port
        from grpc_reflection.v1alpha.proto_reflection_descriptor_database import (
            ProtoReflectionDescriptorDatabase,
        )
        from signals_engine.client import channel

        target = f"127.0.0.1:{engine.bound_port}"
        with channel(target) as opened:
            database = ProtoReflectionDescriptorDatabase(opened)
            vocabulary = database.FindFileContainingSymbol(
                "zndx.semantica.v1.Vocabulary"
            )
    finally:
        engine.stop()
    assert "zndx.agent.v1.Agents" in names
    assert "zndx.semantica.v1.Analytics" in names
    assert "zndx.semantica.v1.Annotations" in names
    assert "zndx.semantica.v1.Decisions" in names
    assert "zndx.semantica.v1.Enrichment" in names
    assert "zndx.semantica.v1.Graph" in names
    assert "zndx.semantica.v1.Markdown" in names
    assert "zndx.semantica.v1.Memories" in names
    assert "zndx.semantica.v1.Ontology" in names
    assert "zndx.semantica.v1.Provenance" in names
    assert "zndx.semantica.v1.Sparql" in names
    assert "zndx.semantica.v1.Temporal" in names
    assert "zndx.semantica.v1.Transfer" in names
    assert "zndx.semantica.v1.Vocabulary" in names
    methods = {
        method.name
        for service in vocabulary.service
        if service.name == "Vocabulary"
        for method in service.method
    }
    assert "ListSchemes" in methods
