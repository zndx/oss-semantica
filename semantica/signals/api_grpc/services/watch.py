"""Graph.Watch. One upstream socket, fanned out to at most 64 subscribers."""

from __future__ import annotations

import json
import os
import queue
import threading
import time
import uuid

import grpc
from google.protobuf import json_format
from google.protobuf.struct_pb2 import Struct

from semantica.signals.api import caller_from_context, http_base
from semantica.signals.api_grpc.errors import reject_caller
from semantica.signals.api_grpc.metrics import (
    resource_exhausted_total,
    unauthenticated_total,
    watch_subscribers,
)
from semantica.signals.wire.zndx.semantica.v1 import (
    graph_pb2,
    graph_pb2_grpc,
    types_pb2,
)

# Fan-out cap. The next subscriber is RESOURCE_EXHAUSTED.
_CAP = 64
HEARTBEAT_SECONDS = 30.0
# A drop has no resume cursor. The pause only keeps a dead socket from spinning.
_RECONNECT_PAUSE = 0.05
_VECTOR_KEYS = (
    "embedding",
    "embeddings",
    "vector",
    "node_embedding",
    "node2vec_embedding",
    "semantic_embedding",
    "reasoning_embedding",
)
_EVENTS = {
    "ADD_NODE": graph_pb2.GRAPH_WATCH_EVENT_ADD_NODE,
    "UPDATE_NODE": graph_pb2.GRAPH_WATCH_EVENT_UPDATE_NODE,
    "REMOVE_NODE": graph_pb2.GRAPH_WATCH_EVENT_REMOVE_NODE,
    "DELETE_NODE": graph_pb2.GRAPH_WATCH_EVENT_DELETE_NODE,
    "ADD_EDGE": graph_pb2.GRAPH_WATCH_EVENT_ADD_EDGE,
    "UPDATE_EDGE": graph_pb2.GRAPH_WATCH_EVENT_UPDATE_EDGE,
    "REMOVE_EDGE": graph_pb2.GRAPH_WATCH_EVENT_REMOVE_EDGE,
    "DELETE_EDGE": graph_pb2.GRAPH_WATCH_EVENT_DELETE_EDGE,
    "RELOAD_GRAPH": graph_pb2.GRAPH_WATCH_EVENT_RELOAD_GRAPH,
    "RESET_GRAPH": graph_pb2.GRAPH_WATCH_EVENT_RESET_GRAPH,
}
_AUTH = object()
_RESYNC = object()
_END = object()


class GraphSocketError(Exception):
    """The upstream socket closed. ``code`` 4401 is a rejected service key."""

    def __init__(self, code: int | None = None) -> None:
        super().__init__("closed" if code is None else code)
        self.code = code


def graph_updates_url() -> str:
    base = http_base()
    if base.startswith("https://"):
        ws = "wss://" + base[len("https://") :]
    elif base.startswith("http://"):
        ws = "ws://" + base[len("http://") :]
    else:
        ws = base
    return ws.rstrip("/") + "/ws/graph-updates"


def _ws_headers() -> dict[str, str]:
    headers: dict[str, str] = {}
    key = (os.environ.get("SEMANTICA_API_KEY") or "").strip()
    if key:
        headers["X-API-Key"] = key
    return headers


def open_graph_socket(url: str, headers: dict[str, str]):
    """One WebSocket. No Origin header, so the browser allowlist does not apply."""
    from websockets.sync.client import connect

    try:
        conn = connect(
            url,
            additional_headers=headers,
            origin=None,
            proxy=None,
            # One graph event. A larger frame drops the socket and resyncs.
            max_size=8 * 1024 * 1024,
            open_timeout=10,
        )
    except Exception as exc:
        raise _socket_error(exc) from exc
    return _WebSocket(conn)


def _socket_error(exc: BaseException) -> GraphSocketError:
    if isinstance(exc, GraphSocketError):
        return exc
    # Close-before-accept becomes HTTP 403 and drops the 4401 code.
    response = getattr(exc, "response", None)
    if getattr(response, "status_code", None) == 403:
        return GraphSocketError(4401)
    rcvd = getattr(exc, "rcvd", None)
    code = getattr(rcvd, "code", None) if rcvd is not None else None
    return GraphSocketError(code)


class _WebSocket:
    def __init__(self, conn) -> None:
        self._conn = conn

    def recv(self, timeout=None):
        try:
            return self._conn.recv(timeout=timeout)
        except TimeoutError:
            raise
        except Exception as exc:
            raise _socket_error(exc) from exc

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:
            return


def _json_ready(value):
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {str(key): _json_ready(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_ready(item) for item in value]
    return str(value)


def _struct(data: dict) -> Struct:
    struct = Struct()
    json_format.ParseDict(_json_ready(data), struct)
    return struct


def _floats(raw) -> list[float] | None:
    if isinstance(raw, dict):
        raw = raw.get("values", raw.get("embedding"))
    if not isinstance(raw, (list, tuple)) or not raw:
        return None
    try:
        return [float(item) for item in raw]
    except (TypeError, ValueError):
        return None


def _node(payload: dict) -> types_pb2.Node:
    props = dict(payload.get("properties") or {})
    vectors: dict[str, list[float]] = {}
    for key in _VECTOR_KEYS:
        if key not in props:
            continue
        vector = _floats(props[key])
        if vector is None:
            continue
        del props[key]
        vectors[key] = vector
    content = payload.get("content")
    if content is None:
        content = props.get("content", "")
    node = types_pb2.Node(
        id=str(payload.get("id") or ""),
        type=str(payload.get("type") or payload.get("node_type") or ""),
        content=str(content or ""),
    )
    valid_from = payload.get("valid_from", props.get("valid_from"))
    valid_until = payload.get("valid_until", props.get("valid_until"))
    if valid_from is not None:
        node.valid_from = str(valid_from)
    if valid_until is not None:
        node.valid_until = str(valid_until)
    if props:
        node.properties.CopyFrom(_struct(props))
    for key, vector in vectors.items():
        node.vectors[key].values.extend(vector)
    return node


def _edge(payload: dict) -> types_pb2.Edge:
    props = dict(payload.get("properties") or payload.get("metadata") or {})
    try:
        weight = float(payload.get("weight"))
    except (TypeError, ValueError):
        weight = 1.0
    edge = types_pb2.Edge(
        id=str(payload.get("id") or payload.get("edge_id") or ""),
        family_id=str(payload.get("familyId") or payload.get("family_id") or ""),
        source=str(payload.get("source_id") or payload.get("source") or ""),
        target=str(payload.get("target_id") or payload.get("target") or ""),
        type=str(payload.get("type") or payload.get("edge_type") or ""),
        weight=weight,
    )
    valid_from = payload.get("valid_from", props.get("valid_from"))
    valid_until = payload.get("valid_until", props.get("valid_until"))
    if valid_from is not None:
        edge.valid_from = str(valid_from)
    if valid_until is not None:
        edge.valid_until = str(valid_until)
    if props:
        edge.properties.CopyFrom(_struct(props))
    return edge


def _shape(payload: dict) -> str:
    source = payload.get("source_id", payload.get("source"))
    target = payload.get("target_id", payload.get("target"))
    if source and target:
        return "edge"
    if any(key in payload for key in ("type", "content", "properties", "node_type")):
        return "node"
    return "extra"


def _mutation(data: dict) -> graph_pb2.WatchEvent:
    event = graph_pb2.WatchEvent(
        event_type=_EVENTS.get(
            str(data.get("event_type") or "").upper(),
            graph_pb2.GRAPH_WATCH_EVENT_UNSPECIFIED,
        ),
        entity_id=str(data.get("entity_id") or ""),
    )
    payload = data.get("payload")
    if isinstance(payload, dict):
        kind = _shape(payload)
        if kind == "node":
            event.node.CopyFrom(_node(payload))
        elif kind == "edge":
            event.edge.CopyFrom(_edge(payload))
        else:
            event.extra.CopyFrom(_struct(payload))
    elif payload is not None:
        event.extra.CopyFrom(_struct({"value": payload}))
    return event


def _event_from(raw) -> graph_pb2.WatchEvent | None:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    if not isinstance(raw, str):
        return None
    try:
        message = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(message, dict):
        return None
    if message.get("event") == "connection_ack":
        return graph_pb2.WatchEvent(connected=True)
    if message.get("event") != "graph_mutation" or not isinstance(
        message.get("data"), dict
    ):
        return None
    return _mutation(message["data"])


class _Subscriber:
    def __init__(self) -> None:
        self.id = uuid.uuid4().hex
        self.queue: queue.Queue = queue.Queue()
        self.closed = False

    def push(self, item) -> None:
        if not self.closed:
            self.queue.put(item)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        self.queue.put(_END)


class _WatchHub:
    def __init__(self) -> None:
        self._cv = threading.Condition()
        self._subs: dict[str, _Subscriber] = {}
        self._ws = None
        self._thread: threading.Thread | None = None

    def acquire(self) -> _Subscriber | None:
        with self._cv:
            if len(self._subs) >= _CAP:
                return None
            sub = _Subscriber()
            self._subs[sub.id] = sub
            watch_subscribers.set(len(self._subs))
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(
                    target=self._loop,
                    name="semantica-graph-watch",
                    daemon=True,
                )
                self._thread.start()
            self._cv.notify_all()
            return sub

    def release(self, sub: _Subscriber) -> None:
        sock = None
        with self._cv:
            current = self._subs.pop(sub.id, None)
            if current is None:
                return
            watch_subscribers.set(len(self._subs))
            current.close()
            if not self._subs:
                sock = self._ws
                self._ws = None
            self._cv.notify_all()
        if sock is not None:
            sock.close()

    def _fanout(self, item) -> None:
        with self._cv:
            subs = list(self._subs.values())
        for sub in subs:
            sub.push(item)

    def _wait_for_subscribers(self) -> None:
        with self._cv:
            while not self._subs:
                self._cv.wait()

    def _wait_until_empty(self) -> None:
        with self._cv:
            while self._subs:
                self._cv.wait()

    def _pause(self) -> None:
        with self._cv:
            if not self._subs:
                return
            self._cv.wait(timeout=_RECONNECT_PAUSE)

    def _loop(self) -> None:
        while True:
            self._wait_for_subscribers()
            try:
                outcome = self._pump()
            except Exception:
                self._fanout(_RESYNC)
                outcome = "drop"
            if outcome == "auth":
                self._wait_until_empty()
            elif outcome == "drop":
                self._pause()

    def _pump(self) -> str:
        try:
            sock = open_graph_socket(graph_updates_url(), _ws_headers())
        except GraphSocketError as exc:
            if exc.code == 4401:
                self._fanout(_AUTH)
                return "auth"
            self._fanout(_RESYNC)
            return "drop"
        except Exception:
            self._fanout(_RESYNC)
            return "drop"
        with self._cv:
            if not self._subs:
                sock.close()
                return "idle"
            self._ws = sock
        try:
            while True:
                with self._cv:
                    if not self._subs:
                        return "idle"
                try:
                    raw = sock.recv(timeout=0.2)
                except TimeoutError:
                    continue
                except GraphSocketError as exc:
                    if exc.code == 4401:
                        self._fanout(_AUTH)
                        return "auth"
                    self._fanout(_RESYNC)
                    return "drop"
                event = _event_from(raw)
                if event is not None:
                    self._fanout(event)
        finally:
            with self._cv:
                if self._ws is sock:
                    self._ws = None
            sock.close()


def _inactive(context) -> bool:
    return not context.is_active()


def _watch(hub: _WatchHub, request, context):
    del request
    headers = caller_from_context(context)
    reject_caller(context, headers)
    sub = hub.acquire()
    if sub is None:
        resource_exhausted_total.inc(method="Watch")
        context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, "resource exhausted")
        return None
    context_done = getattr(context, "add_callback", None)
    if callable(context_done):
        context_done(lambda: hub.release(sub))

    def events():
        last = time.monotonic()
        try:
            while True:
                if _inactive(context):
                    return
                remaining = HEARTBEAT_SECONDS - (time.monotonic() - last)
                if remaining <= 0:
                    last = time.monotonic()
                    yield graph_pb2.WatchEvent(heartbeat=True)
                    continue
                try:
                    item = sub.queue.get(timeout=remaining)
                except queue.Empty:
                    last = time.monotonic()
                    yield graph_pb2.WatchEvent(heartbeat=True)
                    continue
                if item is _END or _inactive(context):
                    return
                if item is _AUTH:
                    unauthenticated_total.inc()
                    context.abort(grpc.StatusCode.UNAUTHENTICATED, "unauthenticated")
                    return
                if item is _RESYNC:
                    yield graph_pb2.WatchEvent(resync_required=True)
                    continue
                if item is None:
                    continue
                yield item
        finally:
            hub.release(sub)

    return events()


def build_native_service():
    """Graph, but only Watch. The other Graph RPCs stay unimplemented."""
    from signals_engine.types import NativeService

    hub = _WatchHub()

    class Servicer(graph_pb2_grpc.GraphServicer):
        def Watch(self, request, context):
            return _watch(hub, request, context)

    full_name = graph_pb2.DESCRIPTOR.services_by_name["Graph"].full_name
    return NativeService(
        add_to_server=graph_pb2_grpc.add_GraphServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
