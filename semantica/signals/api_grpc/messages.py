"""Fill a protobuf message from the JSON a route already returns."""

from __future__ import annotations

from typing import Any

from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.json_format import ParseDict

from semantica.signals.wire.zndx.semantica.v1 import types_pb2

# Same seven keys GraphSession.get_cached_embeddings reads. They leave
# properties on the way out and are not copied back in.
_VECTOR_KEYS = (
    "embedding",
    "embeddings",
    "vector",
    "node_embedding",
    "node2vec_embedding",
    "semantic_embedding",
    "reasoning_embedding",
)

_STRUCT = "google.protobuf.Struct"
_INTS = {
    FieldDescriptor.TYPE_INT32,
    FieldDescriptor.TYPE_INT64,
    FieldDescriptor.TYPE_UINT32,
    FieldDescriptor.TYPE_UINT64,
    FieldDescriptor.TYPE_SINT32,
    FieldDescriptor.TYPE_SINT64,
    FieldDescriptor.TYPE_FIXED32,
    FieldDescriptor.TYPE_FIXED64,
    FieldDescriptor.TYPE_SFIXED32,
    FieldDescriptor.TYPE_SFIXED64,
}
_FLOATS = {FieldDescriptor.TYPE_DOUBLE, FieldDescriptor.TYPE_FLOAT}


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)


def _floats(value: Any) -> list[float] | None:
    if not isinstance(value, (list, tuple)) or not value:
        return None
    try:
        return [float(item) for item in value]
    except (TypeError, ValueError):
        return None


def _lookup(data: dict, field: FieldDescriptor) -> Any:
    if field.name in data:
        return data[field.name]
    if field.json_name in data and field.json_name != field.name:
        return data[field.json_name]
    return None


def _enum_number(
    field: FieldDescriptor, value: Any, enums: dict[str, dict[str, int]]
) -> int:
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    table = enums.get(field.enum_type.name, {})
    text = str(value)
    if text not in table:
        raise ValueError(f"unexpected {field.enum_type.name} {text!r}")
    return table[text]


def _scalar(field: FieldDescriptor, value: Any) -> Any:
    if field.type in _INTS:
        return int(value)
    if field.type in _FLOATS:
        return float(value)
    if field.type == FieldDescriptor.TYPE_BOOL:
        return bool(value)
    if field.type == FieldDescriptor.TYPE_STRING:
        return "" if value is None else str(value)
    return value


def _set_struct(target, value: Any) -> None:
    if isinstance(value, dict):
        ParseDict(_jsonable(value), target)


def json_list(body: Any) -> list:
    if body is None:
        return []
    if isinstance(body, list):
        return body
    raise TypeError(f"expected a JSON list, got {type(body).__name__}")


def fill(message, data: dict, enums: dict[str, dict[str, int]] | None = None):
    """Copy matching JSON keys. Unknown keys and JSON null are left alone."""
    if not isinstance(data, dict):
        raise TypeError(f"expected an object, got {type(data).__name__}")
    tables = enums or {}
    for field in message.DESCRIPTOR.fields:
        value = _lookup(data, field)
        if value is None:
            continue
        _set(message, field, value, tables)
    return message


def _set(message, field: FieldDescriptor, value: Any, enums: dict) -> None:
    if field.type == FieldDescriptor.TYPE_MESSAGE:
        full_name = field.message_type.full_name
        # upb descriptors expose is_repeated and not label.
        if field.is_repeated:
            if not isinstance(value, list):
                return
            for item in value:
                if not isinstance(item, dict):
                    continue
                child = getattr(message, field.name).add()
                if full_name == _STRUCT:
                    _set_struct(child, item)
                else:
                    fill(child, item, enums)
            return
        if full_name == _STRUCT:
            _set_struct(getattr(message, field.name), value)
            return
        if isinstance(value, dict):
            fill(getattr(message, field.name), value, enums)
        return
    if field.type == FieldDescriptor.TYPE_ENUM and not field.is_repeated:
        setattr(message, field.name, _enum_number(field, value, enums))
        return
    if field.is_repeated:
        if not isinstance(value, list):
            return
        getattr(message, field.name).extend(_scalar(field, item) for item in value)
        return
    setattr(message, field.name, _scalar(field, value))


def node_from_http(raw: dict) -> types_pb2.Node:
    """A graph node dict. Embedding keys move onto ``vectors``."""
    props = dict(raw.get("properties") or {})
    content = raw.get("content")
    if content is None:
        content = props.get("content") or ""
    node = types_pb2.Node(
        id=str(raw.get("id") or ""),
        type=str(raw.get("type") or ""),
        content=str(content or ""),
    )
    if raw.get("valid_from"):
        node.valid_from = str(raw["valid_from"])
    if raw.get("valid_until"):
        node.valid_until = str(raw["valid_until"])
    for key in _VECTOR_KEYS:
        packed = _floats(raw.get(key))
        if packed is None:
            packed = _floats(props.get(key))
        if packed is None:
            continue
        props.pop(key, None)
        node.vectors[key].values.extend(packed)
    if props:
        ParseDict(_jsonable(props), node.properties)
    return node


def edge_from_http(raw: dict) -> types_pb2.Edge:
    try:
        weight = float(raw.get("weight", 0.0))
    except (TypeError, ValueError):
        weight = 0.0
    edge = types_pb2.Edge(
        id=str(raw.get("id") or ""),
        family_id=str(raw.get("familyId") or raw.get("family_id") or ""),
        source=str(raw.get("source") or raw.get("source_id") or ""),
        target=str(raw.get("target") or raw.get("target_id") or ""),
        type=str(raw.get("type") or ""),
        weight=weight,
    )
    if raw.get("valid_from"):
        edge.valid_from = str(raw["valid_from"])
    if raw.get("valid_until"):
        edge.valid_until = str(raw["valid_until"])
    props = raw.get("properties") or {}
    if isinstance(props, dict) and props:
        ParseDict(_jsonable(props), edge.properties)
    return edge
