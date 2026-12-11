"""Live alignment rows project onto the entity lookup instead of 500ing."""

from urllib.parse import quote

import pytest

pytest.importorskip("fastapi")

from starlette.testclient import TestClient  # noqa: E402

from semantica.context.context_graph import ContextGraph  # noqa: E402
from semantica.explorer.app import create_app  # noqa: E402
from semantica.explorer.session import GraphSession  # noqa: E402

_SOURCE = "http://example.org/onto-a#Person"
_TARGET = "http://example.org/onto-b#PersonRecord"


def test_entity_alignments_project_the_live_upsert(monkeypatch):
    monkeypatch.setenv("SEMANTICA_ALLOW_ANONYMOUS", "true")
    app = create_app(session=GraphSession(ContextGraph(advanced_analytics=False)))
    payload = {
        "source_uri": _SOURCE,
        "target_uri": _TARGET,
        "relation": "owl:equivalentClass",
        "confidence": 0.91,
        "source": "test",
    }
    with TestClient(app) as client:
        created = client.post("/api/ontology/alignments", json=payload)
        assert created.status_code == 200

        for entity in (_SOURCE, _TARGET):
            listed = client.get("/api/ontology/alignments/" + quote(entity, safe=""))
            assert listed.status_code != 500
            assert listed.status_code == 200
            assert {
                "source": _SOURCE,
                "predicate": "owl:equivalentClass",
                "target": _TARGET,
            } in listed.json()
