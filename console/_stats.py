"""Small statistics helpers shared by the perf harness.

Deliberately tiny and dependency-free: the profiling pipeline must run inside
the cluster image where only the stdlib is guaranteed.
"""

from typing import Iterable, List, Optional


def percentile(values: Iterable[float], q: float) -> Optional[float]:
    """Linear-interpolated percentile (``q`` in 0..1).

    Returns ``None`` for an empty sample so callers never mistake "no data"
    for "zero latency".
    """
    data: List[float] = sorted(v for v in values if v is not None)
    if not data:
        return None
    if not 0.0 <= q <= 1.0:
        raise ValueError(f"q out of range: {q}")
    if len(data) == 1:
        return float(data[0])
    pos = q * (len(data) - 1)
    lower = int(pos)
    upper = min(lower + 1, len(data) - 1)
    weight = pos - lower
    return float(data[lower] * (1.0 - weight) + data[upper] * weight)


def mean(values: Iterable[float]) -> Optional[float]:
    data = [v for v in values if v is not None]
    if not data:
        return None
    return float(sum(data) / len(data))


def rounded(value: Optional[float], digits: int = 3) -> Optional[float]:
    return None if value is None else round(value, digits)
