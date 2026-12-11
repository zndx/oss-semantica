"""``zndx.semantica.v1.Decisions`` on the lattice port.

The servicer is a client of the Explorer HTTP routes. It does not open
the graph. Record and Link copy caller identity from invocation metadata
because those fields are not on the request messages.
"""

from __future__ import annotations

import logging
import math
import time
import urllib.parse
from typing import Any

import grpc
from google.protobuf.json_format import ParseDict

from semantica.signals.api import CALLER_FIELDS, SemanticaApi
from semantica.signals.api_grpc.errors import map_upstream, may_retry
from semantica.signals.api_grpc.metrics import (
    decision_record_errors_total,
    latency_ms,
    requests_total,
    unauthenticated_total,
    upstream_unavailable_total,
)
from semantica.signals.wire.zndx.semantica.v1 import decisions_pb2, decisions_pb2_grpc

log = logging.getLogger("semantica.signals.api_grpc.decisions")

_SERVICE = "zndx.semantica.v1.Decisions"

# Seconds when the peer set no deadline. The lattice deadline table puts a
# decision page or a link at 10s, and a chain, explain, or record at 30s.
# SearchPrecedents is the scenario search, so it waits with Chain and Explain.
_DEADLINE = {
    "List": 10.0,
    "Get": 10.0,
    "Precedents": 10.0,
    "Compliance": 10.0,
    "Link": 10.0,
    "CausalDistance": 30.0,
    "SearchPrecedents": 30.0,
    "Chain": 30.0,
    "Explain": 30.0,
    "Record": 30.0,
}

_CALLER_LIMITS = {
    "x-signals-project": 200,
    "x-signals-agent": 200,
    "x-signals-run-id": 80,
    "x-signals-tx-id": 80,
}

_PROMOTED = frozenset(
    {
        "decision_id",
        "category",
        "scenario",
        "reasoning",
        "outcome",
        "confidence",
        "timestamp",
        "decision_maker",
        "caller_project",
        "caller_agent",
        "run_id",
        "tx_id",
        "policy_id",
        "policy_result",
    }
)

_POLICY_RESULT = {
    decisions_pb2.POLICY_RESULT_CHECKED: "checked",
    decisions_pb2.POLICY_RESULT_PASSED: "passed",
    decisions_pb2.POLICY_RESULT_BLOCKED: "blocked",
    decisions_pb2.POLICY_RESULT_EXCEPTION: "exception",
}
_POLICY_FROM_NAME = {name: code for code, name in _POLICY_RESULT.items()}

_OPTIONAL_STRINGS = (
    "decision_maker",
    "caller_project",
    "caller_agent",
    "run_id",
    "tx_id",
    "policy_id",
)


class _RpcError(Exception):
    def __init__(
        self,
        code: grpc.StatusCode,
        message: str,
        http_status: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status


def _invocation(context) -> dict[str, str]:
    found: dict[str, str] = {}
    for item in context.invocation_metadata() or []:
        found[str(item[0]).lower()] = str(item[1])
    return found


def _caller_headers(meta: dict[str, str]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for _attr, _field, header, _env in CALLER_FIELDS:
        value = meta.get(header, "").strip()
        if value:
            headers[header] = value
    return headers


def _caller_json(meta: dict[str, str]) -> dict[str, str]:
    body: dict[str, str] = {}
    for _attr, field, header, _env in CALLER_FIELDS:
        value = meta.get(header, "").strip()
        if value:
            body[field] = value
    return body


def _gate_mutation(meta: dict[str, str]) -> None:
    project = meta.get("x-signals-project", "").strip()
    if not project:
        raise _RpcError(
            grpc.StatusCode.INVALID_ARGUMENT, "x-signals-project is required"
        )
    for header, limit in _CALLER_LIMITS.items():
        value = meta.get(header, "").strip()
        if len(value) > limit:
            raise _RpcError(
                grpc.StatusCode.INVALID_ARGUMENT,
                f"{header} exceeds {limit} characters",
            )


def _limit(value: int, default: int, upper: int, name: str) -> int:
    # Proto 0 means the field was omitted. That is the HTTP default, not zero.
    if value == 0:
        return default
    if value < 1 or value > upper:
        raise _RpcError(grpc.StatusCode.INVALID_ARGUMENT, f"{name} must be 1..{upper}")
    return value


def _direction(value: int) -> str:
    if value in (
        decisions_pb2.CAUSAL_DIRECTION_UNSPECIFIED,
        decisions_pb2.CAUSAL_DIRECTION_UPSTREAM,
    ):
        return "upstream"
    if value == decisions_pb2.CAUSAL_DIRECTION_DOWNSTREAM:
        return "downstream"
    raise _RpcError(
        grpc.StatusCode.INVALID_ARGUMENT,
        "direction must be upstream or downstream",
    )


def _query(path: str, params: list[tuple[str, Any]]) -> str:
    kept = [(key, value) for key, value in params if value is not None]
    if not kept:
        return path
    return path + "?" + urllib.parse.urlencode(kept)


def _decision_path(decision_id: str, suffix: str = "") -> str:
    if not decision_id:
        raise _RpcError(grpc.StatusCode.INVALID_ARGUMENT, "decision_id is required")
    quoted = urllib.parse.quote(decision_id, safe="")
    return f"/api/decisions/{quoted}{suffix}"


def _route_timeout(context, cap: float) -> float:
    reader = getattr(context, "time_remaining", None)
    if not callable(reader):
        return cap
    try:
        remaining = reader()
    except Exception:
        return cap
    if remaining is None:
        return cap
    try:
        remaining = float(remaining)
    except (TypeError, ValueError):
        return cap
    if math.isinf(remaining):
        return cap
    # The HTTP wait is shorter than the peer deadline so a slow route surfaces
    # as DEADLINE_EXCEEDED instead of the peer cancelling first. Floor at 1s.
    return max(1.0, min(remaining - 5.0, cap))


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return float(value)


def _json_value(value: Any) -> Any:
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return value
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return str(value)


def _first(body: dict, metadata: dict, key: str) -> Any:
    if key in body and body[key] is not None:
        return body[key]
    return metadata.get(key)


def _set_optional(message, field: str, value: Any) -> None:
    if isinstance(value, str) and value:
        setattr(message, field, value)


def _as_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return default
    return int(value)


class DecisionsApi:
    """Map the ten decision RPCs onto ``/api/decisions``."""

    def __init__(self, api: SemanticaApi | None = None) -> None:
        self.api = api if api is not None else SemanticaApi()

    def list(self, request, context):
        def handler(meta: dict[str, str]):
            if request.skip < 0:
                raise _RpcError(grpc.StatusCode.INVALID_ARGUMENT, "skip must be >= 0")
            limit = _limit(request.limit, 50, 500, "limit")
            category = request.category if request.HasField("category") else None
            path = _query(
                "/api/decisions",
                [
                    ("category", category or None),
                    ("skip", request.skip),
                    ("limit", limit),
                ],
            )
            status, body = self._exchange(context, "GET", "List", path, None, meta)
            return self._decision_list(body), status

        return self._run(context, "List", request, handler)

    def causal_distance(self, request, context):
        def handler(meta: dict[str, str]):
            path = _query(
                "/api/decisions/causal-distance",
                [("source", request.source), ("target", request.target)],
            )
            status, body = self._exchange(
                context, "GET", "CausalDistance", path, None, meta
            )
            return self._distance(self._object(body, "causal distance")), status

        return self._run(context, "CausalDistance", request, handler)

    def search_precedents(self, request, context):
        def handler(meta: dict[str, str]):
            if not request.scenario:
                raise _RpcError(
                    grpc.StatusCode.INVALID_ARGUMENT, "scenario is required"
                )
            limit = _limit(request.limit, 5, 20, "limit")
            path = _query(
                "/api/decisions/precedents",
                [("scenario", request.scenario), ("limit", limit)],
            )
            status, body = self._exchange(
                context, "GET", "SearchPrecedents", path, None, meta
            )
            return self._precedent_hits(body), status

        return self._run(context, "SearchPrecedents", request, handler)

    def get(self, request, context):
        def handler(meta: dict[str, str]):
            status, body = self._exchange(
                context,
                "GET",
                "Get",
                _decision_path(request.decision_id),
                None,
                meta,
            )
            return self._decision_message(self._object(body, "decision")), status

        return self._run(context, "Get", request, handler)

    def chain(self, request, context):
        def handler(meta: dict[str, str]):
            direction = _direction(request.direction)
            depth = _limit(request.max_depth, 5, 20, "max_depth")
            path = _query(
                _decision_path(request.decision_id, "/chain"),
                [("direction", direction), ("max_depth", depth)],
            )
            status, body = self._exchange(context, "GET", "Chain", path, None, meta)
            return self._chain(self._object(body, "chain")), status

        return self._run(context, "Chain", request, handler)

    def explain(self, request, context):
        def handler(meta: dict[str, str]):
            depth = _limit(request.max_depth, 5, 20, "max_depth")
            path = _query(
                _decision_path(request.decision_id, "/explain"),
                [("max_depth", depth)],
            )
            status, body = self._exchange(context, "GET", "Explain", path, None, meta)
            return self._explain(self._object(body, "explain")), status

        return self._run(context, "Explain", request, handler)

    def record(self, request, context):
        def handler(meta: dict[str, str]):
            _gate_mutation(meta)
            status, body = self._exchange(
                context,
                "POST",
                "Record",
                "/api/decisions",
                _record_body(request, meta),
                meta,
            )
            return self._decision_message(self._object(body, "decision")), status

        return self._run(context, "Record", request, handler)

    def link(self, request, context):
        def handler(meta: dict[str, str]):
            _gate_mutation(meta)
            # The route returns 404 both when an endpoint is missing and when
            # the edge is already stored. A repeat stays NOT_FOUND.
            status, body = self._exchange(
                context,
                "POST",
                "Link",
                "/api/decisions/link",
                {
                    "source_id": request.source_id,
                    "target_id": request.target_id,
                    "relationship": request.relationship or "CAUSED",
                },
                meta,
            )
            return self._link(self._object(body, "link"), request), status

        return self._run(context, "Link", request, handler)

    def precedents(self, request, context):
        def handler(meta: dict[str, str]):
            limit = _limit(request.limit, 10, 100, "limit")
            path = _query(
                _decision_path(request.decision_id, "/precedents"),
                [("limit", limit)],
            )
            status, body = self._exchange(
                context, "GET", "Precedents", path, None, meta
            )
            return self._decision_list(body), status

        return self._run(context, "Precedents", request, handler)

    def compliance(self, request, context):
        def handler(meta: dict[str, str]):
            status, body = self._exchange(
                context,
                "GET",
                "Compliance",
                _decision_path(request.decision_id, "/compliance"),
                None,
                meta,
            )
            return self._compliance(self._object(body, "compliance")), status

        return self._run(context, "Compliance", request, handler)

    def _exchange(self, context, method: str, rpc: str, path: str, payload, meta):
        timeout = _route_timeout(context, _DEADLINE[rpc])
        return self._attempt(method, path, payload, timeout, _caller_headers(meta))

    def _attempt(self, method: str, path: str, payload, timeout: float, headers):
        try:
            return self.api.call(
                method, path, payload, timeout=timeout, headers=headers
            )
        except Exception as exc:
            if not may_retry(method, exc):
                raise self._fail(exc) from exc
        try:
            return self.api.call(
                method, path, payload, timeout=timeout, headers=headers
            )
        except Exception as exc:
            raise self._fail(exc) from exc

    def _fail(self, exc: BaseException) -> _RpcError:
        if isinstance(exc, _RpcError):
            return exc
        mapped = map_upstream(exc)
        if mapped.code == grpc.StatusCode.UNAVAILABLE and mapped.http_status is None:
            upstream_unavailable_total.inc()
        if mapped.code == grpc.StatusCode.UNAUTHENTICATED:
            unauthenticated_total.inc()
            log.error("semantica rejected the api key")
        return _RpcError(mapped.code, mapped.message, mapped.http_status)

    def _run(self, context, rpc: str, request, handler):
        started = time.perf_counter()
        meta = _invocation(context)
        response = None
        http_status = None
        failure: _RpcError | None = None
        try:
            response, http_status = handler(meta)
        except _RpcError as err:
            failure = err
        except Exception as exc:
            failure = self._fail(exc)
        code = grpc.StatusCode.OK if failure is None else failure.code
        detail = "" if failure is None else failure.message
        if failure is not None:
            http_status = failure.http_status
        self._observe(rpc, meta, code, http_status, started, request, response, detail)
        if failure is None:
            return response
        if rpc == "Record":
            decision_record_errors_total.inc()
        context.abort(code, failure.message)
        return None

    def _observe(
        self, rpc, meta, code, http_status, started, request, response, detail: str
    ) -> None:
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        requests_total.inc(service="Decisions", method=rpc, code=code.name)
        latency_ms.observe(elapsed_ms)
        response_bytes = 0 if response is None else response.ByteSize()
        log.info(
            "service=%s method=%s project=%s agent=%s code=%s http_status=%s "
            "latency_ms=%.1f request_bytes=%s response_bytes=%s",
            _SERVICE,
            rpc,
            meta.get("x-signals-project", ""),
            meta.get("x-signals-agent", ""),
            code.name,
            "-" if http_status is None else http_status,
            elapsed_ms,
            request.ByteSize(),
            response_bytes,
        )
        if code != grpc.StatusCode.OK:
            log.debug("detail=%s", detail[:200])

    def _object(self, body: Any, what: str) -> dict:
        if not isinstance(body, dict):
            raise _RpcError(grpc.StatusCode.INTERNAL, f"{what} was not an object")
        return body

    def _decision_list(self, body: Any):
        if not isinstance(body, list):
            raise _RpcError(grpc.StatusCode.INTERNAL, "decision list was not a list")
        response = decisions_pb2.ListDecisionsResponse()
        for item in body:
            response.decisions.add().CopyFrom(self._decision_message(item))
        return response

    def _precedent_hits(self, body: Any):
        if not isinstance(body, list):
            raise _RpcError(grpc.StatusCode.INTERNAL, "precedent list was not a list")
        response = decisions_pb2.SearchPrecedentsResponse()
        for item in body:
            if not isinstance(item, dict):
                raise _RpcError(grpc.StatusCode.INTERNAL, "precedent was not an object")
            hit = response.hits.add()
            # The route writes the score on metadata.similarity. Lift it onto
            # the hit so it is not only inside Decision.extra.
            hit.decision.CopyFrom(
                self._decision_message(item, drop=frozenset({"similarity"}))
            )
            metadata = item.get("metadata")
            raw = metadata.get("similarity") if isinstance(metadata, dict) else None
            score = _number(raw)
            if score is None:
                continue
            hit.similarity = score
            hit.similarity_present = True
        return response

    def _decision_message(self, body: Any, drop: frozenset[str] = frozenset()):
        raw = self._object(body, "decision")
        metadata = raw.get("metadata")
        if not isinstance(metadata, dict):
            metadata = {}
        message = decisions_pb2.Decision()
        message.decision_id = str(
            _first(raw, metadata, "decision_id") or metadata.get("id") or ""
        )
        message.category = str(_first(raw, metadata, "category") or "")
        message.scenario = str(_first(raw, metadata, "scenario") or "")
        message.reasoning = str(_first(raw, metadata, "reasoning") or "")
        message.outcome = str(_first(raw, metadata, "outcome") or "")
        confidence = _number(_first(raw, metadata, "confidence"))
        if confidence is not None:
            message.confidence = confidence
        self._set_timestamp(message, _first(raw, metadata, "timestamp"))
        for field in _OPTIONAL_STRINGS:
            _set_optional(message, field, _first(raw, metadata, field))
        policy = _first(raw, metadata, "policy_result")
        if isinstance(policy, str):
            message.policy_result = _POLICY_FROM_NAME.get(
                policy, decisions_pb2.POLICY_RESULT_UNSPECIFIED
            )
        extra: dict[str, Any] = {}
        for key, value in metadata.items():
            if key in _PROMOTED or key in drop:
                continue
            extra[str(key)] = _json_value(value)
        if extra:
            ParseDict(extra, message.extra)
        return message

    def _set_timestamp(self, message, value: Any) -> None:
        if isinstance(value, str) and value:
            message.timestamp = value
            return
        number = _number(value)
        if number is None:
            return
        from datetime import datetime, timezone

        try:
            message.timestamp = datetime.fromtimestamp(
                number, tz=timezone.utc
            ).isoformat()
        except (OverflowError, OSError, ValueError):
            return

    def _steps(self, raw: Any):
        if not isinstance(raw, list):
            raise _RpcError(grpc.StatusCode.INTERNAL, "causal chain was not a list")
        steps = []
        for item in raw:
            steps.append(self._step(item))
        return steps

    def _step(self, raw: Any):
        if not isinstance(raw, dict):
            raise _RpcError(grpc.StatusCode.INTERNAL, "causal step was not an object")
        step = decisions_pb2.CausalStep()
        step.id = str(raw.get("id") or "")
        step.type = str(raw.get("type") or "")
        step.content = str(raw.get("content") or "")
        step.relationship = str(raw.get("relationship") or "")
        hop = raw.get("hop")
        if isinstance(hop, bool):
            hop_value = None
        elif isinstance(hop, int):
            hop_value = hop
        elif isinstance(hop, float) and hop.is_integer():
            hop_value = int(hop)
        else:
            hop_value = None
        if hop_value is not None:
            step.hop = hop_value
        step.scenario = str(raw.get("scenario") or "")
        step.reasoning = str(raw.get("reasoning") or "")
        step.outcome = str(raw.get("outcome") or "")
        confidence = _number(raw.get("confidence"))
        if confidence is not None:
            step.confidence = confidence
        for field in ("decision_maker", "caller_project", "run_id", "tx_id"):
            _set_optional(step, field, raw.get(field))
        return step

    def _chain(self, body: dict):
        message = decisions_pb2.ChainResponse()
        message.decision_id = str(body.get("decision_id") or "")
        direction = body.get("direction")
        message.direction = (
            decisions_pb2.CAUSAL_DIRECTION_DOWNSTREAM
            if direction == "downstream"
            else decisions_pb2.CAUSAL_DIRECTION_UPSTREAM
        )
        for step in self._steps(body.get("chain") or []):
            message.chain.add().CopyFrom(step)
        return message

    def _explain(self, body: dict):
        message = decisions_pb2.ExplainResponse()
        message.decision_id = str(body.get("decision_id") or "")
        for step in self._steps(body.get("upstream") or []):
            message.upstream.add().CopyFrom(step)
        for step in self._steps(body.get("downstream") or []):
            message.downstream.add().CopyFrom(step)
        message.total_connections = _as_int(body.get("total_connections"))
        return message

    def _distance(self, body: dict):
        message = decisions_pb2.CausalDistance()
        message.source_id = str(body.get("source_id") or "")
        message.target_id = str(body.get("target_id") or "")
        for item in body.get("causal_path") or []:
            message.causal_path.append(str(item))
        message.causal_hop_count = _as_int(body.get("causal_hop_count"))
        for item in body.get("intermediate_decisions") or []:
            message.intermediate_decisions.append(str(item))
        decay = _number(body.get("confidence_decay"))
        if decay is not None:
            message.confidence_decay = decay
        # An unreachable pair is HTTP 200 with an empty path and no weakest link.
        weakest = body.get("weakest_link")
        if isinstance(weakest, dict):
            link = message.weakest_link
            link.source = str(weakest.get("source") or "")
            link.target = str(weakest.get("target") or "")
            weight = _number(weakest.get("edge_weight"))
            if weight is not None:
                link.edge_weight = weight
        message.interpretation = str(body.get("interpretation") or "")
        return message

    def _link(self, body: dict, request):
        message = decisions_pb2.LinkDecisionsResponse()
        message.source_id = str(body.get("source_id") or request.source_id)
        message.target_id = str(body.get("target_id") or request.target_id)
        message.relationship = str(
            body.get("relationship") or request.relationship or "CAUSED"
        )
        return message

    def _compliance(self, body: dict):
        message = decisions_pb2.ComplianceResponse()
        message.decision_id = str(body.get("decision_id") or "")
        message.compliant = bool(body.get("compliant"))
        for item in body.get("violations") or []:
            if not isinstance(item, dict):
                continue
            violation = message.violations.add()
            violation.policy_id = str(item.get("policy_id") or "")
            violation.type = str(item.get("type") or "")
            metadata = item.get("metadata")
            if isinstance(metadata, dict) and metadata:
                ParseDict(_json_value(metadata), violation.metadata)
        return message


def _record_body(request, meta: dict[str, str]) -> dict[str, Any]:
    if not request.HasField("confidence"):
        raise _RpcError(grpc.StatusCode.INVALID_ARGUMENT, "confidence is required")
    confidence = float(request.confidence)
    if confidence < 0.0 or confidence > 1.0:
        raise _RpcError(
            grpc.StatusCode.INVALID_ARGUMENT, "confidence must be between 0 and 1"
        )
    payload: dict[str, Any] = {
        "category": request.category,
        "scenario": request.scenario,
        "reasoning": request.reasoning,
        "outcome": request.outcome,
        "confidence": confidence,
        "entities": list(request.entities),
        "relationship": request.relationship or "CAUSED",
    }
    if request.HasField("decision_maker"):
        payload["decision_maker"] = request.decision_maker
    if request.HasField("caused_by"):
        payload["caused_by"] = request.caused_by
    if request.HasField("policy_id"):
        payload["policy_id"] = request.policy_id
    if request.policy_result != decisions_pb2.POLICY_RESULT_UNSPECIFIED:
        # Stored as given. HTTP rewrites outcome when the value is blocked.
        name = _POLICY_RESULT.get(request.policy_result)
        if name is None:
            raise _RpcError(
                grpc.StatusCode.INVALID_ARGUMENT, "policy_result is invalid"
            )
        payload["policy_result"] = name
    payload.update(_caller_json(meta))
    return payload


def build_native_service(api: SemanticaApi | None = None):
    """Return the one Decisions ``NativeService`` the registrar appends."""
    from signals_engine.types import NativeService

    host = DecisionsApi(api)
    full_name = decisions_pb2.DESCRIPTOR.services_by_name["Decisions"].full_name

    class Servicer(decisions_pb2_grpc.DecisionsServicer):
        def List(self, request, context):
            return host.list(request, context)

        def CausalDistance(self, request, context):
            return host.causal_distance(request, context)

        def SearchPrecedents(self, request, context):
            return host.search_precedents(request, context)

        def Get(self, request, context):
            return host.get(request, context)

        def Chain(self, request, context):
            return host.chain(request, context)

        def Explain(self, request, context):
            return host.explain(request, context)

        def Record(self, request, context):
            return host.record(request, context)

        def Link(self, request, context):
            return host.link(request, context)

        def Precedents(self, request, context):
            return host.precedents(request, context)

        def Compliance(self, request, context):
            return host.compliance(request, context)

    return NativeService(
        add_to_server=decisions_pb2_grpc.add_DecisionsServicer_to_server,
        servicer=Servicer(),
        full_name=full_name,
    )
