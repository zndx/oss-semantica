"""Discover one NativeService per module under services/."""

from __future__ import annotations

import logging
import sys
from collections.abc import Iterator
from importlib import import_module
from pkgutil import iter_modules

import grpc

from semantica.signals.api_grpc.limits import HeavyClassFull, heavy_slot
from semantica.signals.api_grpc.metrics import resource_exhausted_total
from semantica.signals.api_grpc.policy import PolicyHook

log = logging.getLogger("semantica.signals.api_grpc")


def _metadata(context) -> dict[str, str]:
    found: dict[str, str] = {}
    for item in context.invocation_metadata() or []:
        found[str(item[0]).lower()] = str(item[1])
    return found


def _abort(context, code: grpc.StatusCode, message: str) -> None:
    context.abort(code, message)


def _rpc_names(servicer: object) -> list[str]:
    names: list[str] = []
    seen: set[str] = set()
    for cls in type(servicer).mro():
        if cls is object:
            continue
        for name, value in vars(cls).items():
            if name.startswith("_") or name in seen or not callable(value):
                continue
            seen.add(name)
            names.append(name)
    return names


class _StreamLease:
    """Holds a heavy slot until the server stream finishes or is closed.

    ``close`` on the inner iterator stays off the ``next`` path so a closer
    that raises cannot replace StopIteration or the error from the body.
    """

    def __init__(self, inner: Iterator, lease) -> None:
        self._inner = inner
        self._lease = lease
        self._released = False

    def __iter__(self) -> "_StreamLease":
        return self

    def __next__(self):
        try:
            return next(self._inner)
        except BaseException:
            self._release_slot()
            raise

    def close(self) -> None:
        self._release_slot()
        closer = getattr(self._inner, "close", None)
        if callable(closer):
            closer()

    def _release_slot(self) -> None:
        if self._released:
            return
        self._released = True
        self._lease.__exit__(None, None, None)

    def __del__(self) -> None:
        self._release_slot()


def guard_servicer(servicer: object, hook: PolicyHook, full_name: str) -> object:
    """Run the policy hook, then the heavy slot, then the family method."""
    for name in _rpc_names(servicer):
        original = getattr(servicer, name)
        full_method = f"{full_name}/{name}"

        def wrapped(
            request, context, _original=original, _method=name, _full=full_method
        ):
            labels = _metadata(context)
            project = labels.get("x-signals-project", "")
            agent = labels.get("x-signals-agent", "")
            if not hook.allow(project, agent, _full):
                _abort(context, grpc.StatusCode.PERMISSION_DENIED, "permission denied")
                return None
            lease = heavy_slot(_method)
            try:
                lease.__enter__()
            except HeavyClassFull:
                resource_exhausted_total.inc(method=_method)
                _abort(
                    context, grpc.StatusCode.RESOURCE_EXHAUSTED, "resource exhausted"
                )
                return None
            try:
                result = _original(request, context)
            except BaseException:
                lease.__exit__(*sys.exc_info())
                raise
            # gRPC pulls a server stream after the method returns.
            if lease.holding and isinstance(result, Iterator):
                return _StreamLease(result, lease)
            lease.__exit__(None, None, None)
            return result

        setattr(servicer, name, wrapped)
    return servicer


def _guard_native(service, hook: PolicyHook):
    servicer = getattr(service, "servicer", None)
    full_name = getattr(service, "full_name", "")
    if servicer is None or not full_name:
        return service
    guard_servicer(servicer, hook, full_name)
    return service


def semantica_api(hook: PolicyHook | None = None) -> tuple:
    """Load each services module and append the one NativeService it returns.

    A sequence is not iterated. An import or build failure is logged and
    skipped so Engine and Agents still come up.
    """
    gate = hook if hook is not None else PolicyHook()
    import semantica.signals.api_grpc.services as services

    found = []
    prefix = services.__name__ + "."
    for info in iter_modules(services.__path__, prefix):
        try:
            module = import_module(info.name)
        except Exception:
            log.exception("skipping lattice servicer %s", info.name)
            continue
        builder = getattr(module, "build_native_service", None)
        if not callable(builder):
            continue
        try:
            service = builder()
        except Exception:
            log.exception("skipping lattice servicer %s", info.name)
            continue
        # One return value. Do not iterate a sequence from the module.
        found.append(_guard_native(service, gate))
    return tuple(found)
