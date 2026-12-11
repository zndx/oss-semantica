"""Process-local lattice API instruments and the three lab alerts."""

from __future__ import annotations

import threading
from dataclasses import dataclass

_LATENCY_BUCKETS = (5, 25, 100, 500, 2000, 10000, 60000)


class Counter:
    def __init__(self, name: str, labels: tuple[str, ...] = ()) -> None:
        self.name = name
        self.label_names = labels
        self._values: dict[tuple[str, ...], float] = {}
        self._lock = threading.Lock()

    def inc(self, amount: float = 1, **labels: str) -> None:
        key = tuple(str(labels[name]) for name in self.label_names)
        with self._lock:
            self._values[key] = self._values.get(key, 0.0) + amount

    def value(self, **labels: str) -> float:
        key = tuple(str(labels[name]) for name in self.label_names)
        with self._lock:
            return self._values.get(key, 0.0)

    def total(self) -> float:
        with self._lock:
            return float(sum(self._values.values()))

    def reset(self) -> None:
        with self._lock:
            self._values.clear()


class Histogram:
    def __init__(self, name: str, buckets: tuple[int, ...]) -> None:
        self.name = name
        self.buckets = buckets
        self._counts = {bucket: 0 for bucket in buckets}
        self._counts[float("inf")] = 0
        self._sum = 0.0
        self._n = 0
        self._lock = threading.Lock()

    def observe(self, value: float) -> None:
        with self._lock:
            self._n += 1
            self._sum += value
            for bucket in self.buckets:
                if value <= bucket:
                    self._counts[bucket] += 1
            self._counts[float("inf")] += 1

    def count(self) -> int:
        with self._lock:
            return self._n

    def reset(self) -> None:
        with self._lock:
            for key in self._counts:
                self._counts[key] = 0
            self._sum = 0.0
            self._n = 0


class Gauge:
    def __init__(self, name: str) -> None:
        self.name = name
        self._value = 0.0
        self._lock = threading.Lock()

    def set(self, value: float) -> None:
        with self._lock:
            self._value = float(value)

    def value(self) -> float:
        with self._lock:
            return self._value

    def reset(self) -> None:
        self.set(0.0)


requests_total = Counter(
    "semantica_lattice_api_requests_total",
    ("service", "method", "code"),
)
latency_ms = Histogram("semantica_lattice_api_latency_ms", _LATENCY_BUCKETS)
upstream_unavailable_total = Counter("semantica_lattice_api_upstream_unavailable_total")
unauthenticated_total = Counter("semantica_lattice_api_unauthenticated_total")
resource_exhausted_total = Counter(
    "semantica_lattice_api_resource_exhausted_total",
    ("method",),
)
watch_subscribers = Gauge("semantica_lattice_api_watch_subscribers")
decision_record_errors_total = Counter(
    "semantica_lattice_api_decision_record_errors_total"
)

INSTRUMENTS = (
    requests_total,
    latency_ms,
    upstream_unavailable_total,
    unauthenticated_total,
    resource_exhausted_total,
    watch_subscribers,
    decision_record_errors_total,
)


@dataclass(frozen=True)
class LabAlert:
    metric: str
    condition: str
    for_seconds: float | None = None


# The lab set. Other counters are recorded and not alerted here.
LAB_ALERTS = (
    LabAlert(
        metric=upstream_unavailable_total.name,
        condition="non-zero for 2 minutes",
        for_seconds=120,
    ),
    LabAlert(
        metric=unauthenticated_total.name,
        condition="any increase",
    ),
    LabAlert(
        metric=decision_record_errors_total.name,
        condition="step change",
    ),
)


class _AlertWire:
    """Evaluates LAB_ALERTS against the live counters.

    Baselines start at zero, which is the counter value at process start, so
    the first sample can see an increase or a step.
    """

    def __init__(self) -> None:
        self.unavailable_since: float | None = None
        self._unauthenticated = 0.0
        self._decision_errors = 0.0

    def firing(self, now: float) -> tuple[str, ...]:
        fired: list[str] = []
        unavailable = LAB_ALERTS[0]
        if upstream_unavailable_total.total() > 0:
            if self.unavailable_since is None:
                self.unavailable_since = now
            elif now - self.unavailable_since >= (unavailable.for_seconds or 0):
                fired.append(unavailable.metric)
        else:
            self.unavailable_since = None

        current_unauth = unauthenticated_total.total()
        if current_unauth > self._unauthenticated:
            fired.append(LAB_ALERTS[1].metric)
        self._unauthenticated = current_unauth

        current_decisions = decision_record_errors_total.total()
        if current_decisions != self._decision_errors:
            fired.append(LAB_ALERTS[2].metric)
        self._decision_errors = current_decisions
        return tuple(fired)


_wire = _AlertWire()


def firing_lab_alerts(now: float) -> tuple[str, ...]:
    return _wire.firing(now)


def reset_metrics() -> None:
    global _wire
    for instrument in INSTRUMENTS:
        instrument.reset()
    _wire = _AlertWire()


def register_metrics() -> tuple[object, ...]:
    """The names exist for the life of the process. Family RPCs increment them."""
    return INSTRUMENTS
