"""Shared runtime assembly for Explorer entry points."""

import asyncio
from typing import Any, Dict, Optional

from fastapi import FastAPI

from ..context.agent_memory import AgentMemory
from .dependencies import current_caller_stamp
from .session import GraphSession
from .workers import install_worker_context

_MISSING = object()
_NODE_EVENTS = {"ADD_NODE", "UPDATE_NODE"}
_EDGE_EVENTS = {"ADD_EDGE", "UPDATE_EDGE"}


def _assign(mapping: Dict[str, Any], key: str, value: str) -> None:
    # Equal values stay. A different body value is what the header overwrites.
    if mapping.get(key, _MISSING) == value:
        return
    mapping[key] = value


def _payload_properties(payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    props = payload.get("properties")
    if props is None:
        props = {}
        payload["properties"] = props
    if not isinstance(props, dict):
        return None
    return props


def _stamp_caller(
    session: GraphSession,
    event_type: str,
    entity_id: str,
    payload: Dict[str, Any],
) -> None:
    """Write caller headers onto the live object and the callback payload.

    ``ContextNode.to_dict`` copies ``properties``. Mutating that copy updates
    the warehouse row and leaves ``GetNode``, which reads the live node, unchanged
    until a restart hydrates an empty graph. Edges alias ``metadata`` today;
    the explicit ``metadata`` write does not depend on that.
    """
    stamps = current_caller_stamp()
    if not stamps or not isinstance(payload, dict):
        return
    event = str(event_type or "").upper()
    if event in _NODE_EVENTS:
        node = session.graph.nodes.get(entity_id)
        live = getattr(node, "properties", None) if node is not None else None
    elif event in _EDGE_EVENTS:
        edge = session.graph._edge_index.get(entity_id)
        live = getattr(edge, "metadata", None) if edge is not None else None
    else:
        return
    props = _payload_properties(payload)
    if not isinstance(live, dict):
        live = None
    for key, value in stamps.items():
        if live is not None:
            _assign(live, key, value)
        if props is not None:
            _assign(props, key, value)


def explorer_capabilities(agent_memory: Optional[AgentMemory]) -> Dict[str, bool]:
    """Describe optional Explorer features exposed by the current host."""
    return {"agent_memory": agent_memory is not None}


def install_mutation_bridge(app: FastAPI, session: GraphSession) -> None:
    """Keep Explorer indexes and WebSocket clients in sync with graph writes."""
    install_worker_context()
    if getattr(app.state, "_semantica_mutation_bridge_session", None) is session:
        return
    previous_callback = getattr(session.graph, "mutation_callback", None)

    def on_mutation(event_type: str, entity_id: str, payload: dict) -> None:
        _stamp_caller(session, event_type, entity_id, payload)
        session.handle_graph_mutation(event_type, entity_id, payload)
        if callable(previous_callback):
            previous_callback(event_type, entity_id, payload)
        loop = getattr(app.state, "event_loop", None)
        manager = getattr(app.state, "ws_manager", None)
        if loop is None or manager is None or loop.is_closed():
            return
        asyncio.run_coroutine_threadsafe(
            manager.broadcast(
                "graph_mutation",
                {
                    "event_type": event_type,
                    "entity_id": entity_id,
                    "payload": payload,
                },
            ),
            loop,
        )

    session.graph.mutation_callback = on_mutation
    app.state._semantica_mutation_bridge = on_mutation
    app.state._semantica_mutation_bridge_session = session
