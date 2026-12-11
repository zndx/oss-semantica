"""Process-local lattice API instruments and the three lab alerts."""

from __future__ import annotations

import threading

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


# Rows a lab alert reads. This process does not evaluate them.
LAB_ALERTS = (
    (upstream_unavailable_total.name, "non-zero for 120s"),
    (unauthenticated_total.name, "any increase"),
    (decision_record_errors_total.name, "step change"),
)


def reset_metrics() -> None:
    for instrument in INSTRUMENTS:
        instrument.reset()


def register_metrics() -> tuple[object, ...]:
    """The names exist for the life of the process. Family RPCs increment them."""
    return INSTRUMENTS
