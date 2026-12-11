"""SHACL deadline and the heavy-class slot shared by family methods."""

from __future__ import annotations

import os
import threading

# ontology.py reads this same string when the variable is unset.
_SHACL_TIMEOUT_DEFAULT = "15.0"

HEAVY_METHODS = frozenset(
    {
        "ValidateShacl",
        "Dedup",
        "PredictLinks",
        "SuggestAlignments",
        "Export",
        "Execute",
        "GetGraph",
    }
)

_HEAVY_SLOTS = 4
_heavy = threading.BoundedSemaphore(_HEAVY_SLOTS)


class HeavyClassFull(Exception):
    """The fifth heavy call. The method has not started."""


def reset_heavy_slots() -> None:
    global _heavy
    _heavy = threading.BoundedSemaphore(_HEAVY_SLOTS)


def shacl_route_cap() -> float:
    return float(os.environ.get("SEMANTICA_MAX_SHACL_TIMEOUT", _SHACL_TIMEOUT_DEFAULT))


def shacl_deadline(peer_deadline_s: float | None = None) -> float:
    """Servicer wait. The peer's deadline wins; otherwise the route cap plus 5 s."""
    if peer_deadline_s is not None:
        return peer_deadline_s
    return shacl_route_cap() + 5.0


# socket.settimeout rejects a value above this. A peer with no deadline
# reports about 9e18, which is that sentinel, not a wait.
_MAX_SOCKET_TIMEOUT = 2**31 - 1


def peer_deadline(context, default: float | None) -> float | None:
    """Seconds the peer has left, or ``default`` when the peer set no deadline."""
    remaining = context.time_remaining()
    if remaining is None or remaining > _MAX_SOCKET_TIMEOUT:
        return default
    return remaining


def is_heavy(method: str) -> bool:
    return method in HEAVY_METHODS


class _HeavyLease:
    def __init__(self, method: str) -> None:
        self._method = method
        self._held = False

    @property
    def holding(self) -> bool:
        return self._held

    def __enter__(self) -> "_HeavyLease":
        if not is_heavy(self._method):
            return self
        if not _heavy.acquire(blocking=False):
            raise HeavyClassFull(self._method)
        self._held = True
        return self

    def __exit__(self, *args: object) -> bool:
        if self._held:
            _heavy.release()
        return False


def heavy_slot(method: str) -> _HeavyLease:
    """Context manager. Methods outside the heavy class do not take a slot."""
    return _HeavyLease(method)
