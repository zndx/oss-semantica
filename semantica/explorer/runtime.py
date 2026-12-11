"""Shared runtime assembly for Explorer entry points."""

import asyncio
import contextvars
from typing import Any, Callable, Dict, Optional

from fastapi import FastAPI

from ..context.agent_memory import AgentMemory
from .dependencies import current_caller_stamp
from .session import GraphSession

_submit = asyncio.to_thread
_NODE_EVENTS = {"ADD_NODE", "UPDATE_NODE"}
_EDGE_EVENTS = {"ADD_EDGE", "UPDATE_EDGE"}


def _assign(mapping: Dict[str, Any], key: str, value: str) -> None:
    # An equal header is already stored. A missing key is not equal.
    if mapping.get(key) != value:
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
    """Stamp live maps and the payload. to_dict overlays metadata."""
    stamps = current_caller_stamp()
    if not stamps or not isinstance(payload, dict):
        return
    event = str(event_type or "").upper()
    if event in _NODE_EVENTS:
        entity = session.graph.nodes.get(entity_id)
        attrs = ("properties", "metadata")
    elif event in _EDGE_EVENTS:
        entity = session.graph._edge_index.get(entity_id)
        attrs = ("metadata",)
    else:
        return
    maps = []
    if entity is not None:
        for attr in attrs:
            mapping = getattr(entity, attr, None)
            if isinstance(mapping, dict):
                maps.append(mapping)
    props = _payload_properties(payload)
    for key, value in stamps.items():
        for mapping in maps:
            _assign(mapping, key, value)
        if props is not None:
            _assign(props, key, value)


async def to_thread(func: Callable[..., Any], /, *args: Any, **kwargs: Any) -> Any:
    """Run ``func`` in a copied context. 3.10 ``to_thread`` drops contextvars."""
    ctx = contextvars.copy_context()
    return await _submit(ctx.run, func, *args, **kwargs)


def install_worker_context() -> None:
    """Make ``asyncio.to_thread`` use :func:`to_thread`."""
    if asyncio.to_thread is to_thread:
        return
    asyncio.to_thread = to_thread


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
