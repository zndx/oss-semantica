"""Caller metadata wins over a model argument, and the HTTP client forwards it."""

import json
import urllib.request

from semantica.signals.acp_driver import _mcp_env
from semantica.signals.agents import Caller, caller_from
from semantica.signals.api import SemanticaApi
from semantica.signals.tool_server import _call, _tools


class _Request:
    def __init__(self, kwargs_json="", run_id="run-1", tx_id="tx-1"):
        self.kwargs_json = kwargs_json
        self.run_id = run_id
        self.tx_id = tx_id
        self.reason = ""


class _Context:
    def __init__(self, metadata):
        self._metadata = metadata

    def invocation_metadata(self):
        return self._metadata


def test_caller_from_prefers_nonempty_metadata_over_kwargs():
    caller = caller_from(
        _Request(
            kwargs_json='{"caller_project":"forged","caller_agent":"forged-agent"}'
        ),
        _Context([("X-Signals-Project", "hermes"), ("x-signals-agent", "overwatch")]),
    )
    assert caller.project == "hermes"
    assert caller.agent == "overwatch"
    assert caller.run_id == "run-1"
    assert caller.tx_id == "tx-1"


def test_caller_from_keeps_kwargs_when_metadata_is_absent():
    caller = caller_from(
        _Request(kwargs_json='{"caller_project":"scripted","caller_agent":"script"}'),
        _Context([("x-signals-project", "  ")]),
    )
    assert caller.project == "scripted"
    assert caller.agent == "script"


def test_mcp_env_passes_the_metadata_winning_caller():
    caller = Caller(project="hermes", agent="overwatch", run_id="run-7", tx_id="tx-7")
    env = _mcp_env(
        {
            "SEMANTICA_HTTP_URL": "http://127.0.0.1:8070",
            "SEMANTICA_API_KEY": "lab-key",
            "PATH": "/bin",
            "UNRELATED": "no",
            "SEMANTICA_CALLER_PROJECT": "stale",
        },
        caller,
    )
    values = {item.name: item.value for item in env}
    assert values["SEMANTICA_CALLER_PROJECT"] == "hermes"
    assert values["SEMANTICA_CALLER_AGENT"] == "overwatch"
    assert values["SEMANTICA_CALLER_RUN_ID"] == "run-7"
    assert values["SEMANTICA_CALLER_TX_ID"] == "tx-7"
    assert values["SEMANTICA_HTTP_URL"] == "http://127.0.0.1:8070"
    assert values["SEMANTICA_API_KEY"] == "lab-key"
    assert "UNRELATED" not in values

    blank = {item.name for item in _mcp_env({}, Caller(project="hermes"))}
    assert blank == {"SEMANTICA_CALLER_PROJECT"}


def test_record_decision_schema_drops_caller_fields():
    schema = next(tool for tool in _tools() if tool["name"] == "record_decision")
    properties = schema["inputSchema"]["properties"]
    for key in ("caller_project", "caller_agent", "run_id", "tx_id"):
        assert key not in properties


def test_model_caller_loses_and_upstream_json_carries_the_header(monkeypatch):
    monkeypatch.setenv("SEMANTICA_CALLER_PROJECT", "hermes")
    monkeypatch.setenv("SEMANTICA_CALLER_AGENT", "overwatch")
    monkeypatch.setenv("SEMANTICA_CALLER_RUN_ID", "run-7")
    monkeypatch.setenv("SEMANTICA_CALLER_TX_ID", "tx-7")
    captured = {}

    class _Response:
        status = 201

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b'{"decision_id":"d1"}'

    def urlopen(request, timeout=None):
        captured["headers"] = {
            key.lower(): value for key, value in request.header_items()
        }
        captured["body"] = json.loads(request.data.decode())
        return _Response()

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    result = _call(
        SemanticaApi(base="http://127.0.0.1:9"),
        "record_decision",
        {
            "category": "ontology_request",
            "scenario": "The model named a different project.",
            "reasoning": "The child environment is the lattice caller.",
            "outcome": "accepted",
            "confidence": 0.5,
            "caller_project": "forged",
            "caller_agent": "forged-agent",
            "run_id": "forged-run",
            "tx_id": "forged-tx",
            "policy_id": "audit",
        },
    )
    assert result == {"decision_id": "d1"}
    assert captured["body"]["caller_project"] == "hermes"
    assert captured["body"]["caller_agent"] == "overwatch"
    assert captured["body"]["run_id"] == "run-7"
    assert captured["body"]["tx_id"] == "tx-7"
    assert captured["body"]["policy_id"] == "audit"
    assert captured["headers"]["x-signals-project"] == "hermes"
    assert captured["headers"]["x-signals-agent"] == "overwatch"
    assert captured["headers"]["x-signals-run-id"] == "run-7"
    assert captured["headers"]["x-signals-tx-id"] == "tx-7"


def test_absent_caller_env_is_not_forwarded(monkeypatch):
    for name in (
        "SEMANTICA_CALLER_PROJECT",
        "SEMANTICA_CALLER_AGENT",
        "SEMANTICA_CALLER_RUN_ID",
        "SEMANTICA_CALLER_TX_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    captured = {}

    class _Response:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b"{}"

    def urlopen(request, timeout=None):
        captured["headers"] = {
            key.lower(): value for key, value in request.header_items()
        }
        captured["body"] = json.loads(request.data.decode())
        return _Response()

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    _call(
        SemanticaApi(base="http://127.0.0.1:9"),
        "record_decision",
        {
            "category": "ontology_request",
            "scenario": "No lattice caller was supplied.",
            "reasoning": "A model field must not stick.",
            "outcome": "accepted",
            "confidence": 0.5,
            "caller_project": "forged",
            "run_id": "forged-run",
        },
    )
    assert "caller_project" not in captured["body"]
    assert "run_id" not in captured["body"]
    assert "x-signals-project" not in captured["headers"]
    assert "x-signals-run-id" not in captured["headers"]
