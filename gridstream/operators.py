"""Stream operators: dedup, event-time windows with watermarks, anomaly detection.

Every operator keeps its state in plain dicts that can be serialized to JSON,
so the processor can checkpoint and restore it exactly.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

from .events import NOMINAL_HZ, Event

# ---- watermarks --------------------------------------------------------------


class Watermarks:
    """Tracks event-time progress per partition.

    The watermark says: we believe no more events older than this will
    arrive. It is the *minimum* over partitions of their max event time,
    minus the allowed lateness. Taking the minimum matters: if one partition
    is behind, a global maximum would close its windows early and drop its
    events as late.

    A partition that stops receiving data would hold the watermark back
    forever, so a partition idle for `idle_after` seconds of wall time is
    left out until it speaks again. idle_after=None disables that, which
    makes replays fully deterministic (used in tests).
    """

    def __init__(self, partitions: int, allowed_lateness: float, idle_after: float | None = 10.0):
        self.partitions = partitions
        self.allowed_lateness = allowed_lateness
        self.idle_after = idle_after
        self.max_ts: dict[int, float] = {}
        self.last_seen_wall: dict[int, float] = {}
        self.first_wall: float | None = None
        self.forced: float | None = None  # set at end of stream to flush everything

    def observe(self, partition: int, ts: float, wall: float) -> None:
        if self.first_wall is None:
            self.first_wall = wall
        if ts > self.max_ts.get(partition, -math.inf):
            self.max_ts[partition] = ts
        self.last_seen_wall[partition] = wall

    def current(self, wall: float) -> float:
        if self.forced is not None:
            return self.forced
        if not self.max_ts:
            return -math.inf
        if self.idle_after is None:
            if len(self.max_ts) < self.partitions:
                return -math.inf  # some partition has not reported yet
            return min(self.max_ts.values()) - self.allowed_lateness
        waited = wall - (self.first_wall if self.first_wall is not None else wall)
        if len(self.max_ts) < self.partitions and waited < self.idle_after:
            return -math.inf
        active = [m for p, m in self.max_ts.items() if wall - self.last_seen_wall[p] < self.idle_after]
        return min(active or self.max_ts.values()) - self.allowed_lateness

    def state(self) -> dict:
        return {"max_ts": self.max_ts}

    def restore(self, s: dict, wall: float) -> None:
        self.max_ts = {int(k): v for k, v in s["max_ts"].items()}
        self.last_seen_wall = {p: wall for p in self.max_ts}
        self.first_wall = wall


# ---- dedup ---------------------------------------------------------------


class Deduper:
    """Drops events whose id was already seen. Producers retry on network
    errors, so the same reading can arrive twice. Ids are forgotten once the
    watermark passes them by `horizon` seconds, which keeps memory bounded."""

    def __init__(self, horizon: float):
        self.horizon = horizon
        self.seen: dict[str, float] = {}
        self.dropped = 0

    def is_duplicate(self, e: Event) -> bool:
        if e.event_id in self.seen:
            self.dropped += 1
            return True
        self.seen[e.event_id] = e.ts
        return False

    def prune(self, watermark: float) -> None:
        cutoff = watermark - self.horizon
        if cutoff > -math.inf:
            self.seen = {k: v for k, v in self.seen.items() if v >= cutoff}

    def state(self) -> dict:
        return {"seen": self.seen, "dropped": self.dropped}

    def restore(self, s: dict) -> None:
        self.seen, self.dropped = dict(s["seen"]), int(s["dropped"])


# ---- tumbling windows ----------------------------------------------------------


@dataclass
class WindowAgg:
    events: int = 0
    load_sum: float = 0.0
    load_max: float = -math.inf
    freq_min: float = math.inf
    freq_max: float = -math.inf
    volt_sum: float = 0.0
    substations: list[str] = field(default_factory=list)  # kept small: distinct count

    def add(self, e: Event) -> None:
        self.events += 1
        self.load_sum += e.load_mw
        self.load_max = max(self.load_max, e.load_mw)
        self.freq_min = min(self.freq_min, e.freq_hz)
        self.freq_max = max(self.freq_max, e.freq_hz)
        self.volt_sum += e.voltage_kv
        if e.substation not in self.substations:
            self.substations.append(e.substation)


@dataclass(frozen=True)
class WindowResult:
    zone: str
    window_start: float
    window_end: float
    events: int
    substations: int
    avg_load_mw: float
    max_load_mw: float
    total_load_mw: float  # sum of per-substation average load
    min_freq_hz: float
    max_freq_hz: float
    avg_voltage_kv: float


class TumblingWindows:
    """Per-zone fixed windows on event time. A window is emitted once, when
    the watermark passes its end. Events for a window that has already been
    emitted are late: they are counted separately, never silently merged."""

    def __init__(self, size: float):
        self.size = size
        self.open: dict[tuple[str, float], WindowAgg] = {}
        self.emitted_through = -math.inf  # every window ending <= this is closed
        self.late: dict[tuple[str, float], int] = {}

    def window_start(self, ts: float) -> float:
        return math.floor(ts / self.size) * self.size

    def add(self, e: Event) -> bool:
        """Returns False if the event is late."""
        start = self.window_start(e.ts)
        if start + self.size <= self.emitted_through:
            key = (e.zone, start)
            self.late[key] = self.late.get(key, 0) + 1
            return False
        self.open.setdefault((e.zone, start), WindowAgg()).add(e)
        return True

    def close_until(self, watermark: float) -> list[WindowResult]:
        """Emit every window whose end is at or before the watermark."""
        if watermark <= self.emitted_through:
            return []
        out = []
        for key in sorted(k for k in self.open if k[1] + self.size <= watermark):
            agg = self.open.pop(key)
            zone, start = key
            n_sub = len(agg.substations)
            out.append(WindowResult(
                zone=zone, window_start=start, window_end=start + self.size, events=agg.events,
                substations=n_sub, avg_load_mw=round(agg.load_sum / agg.events, 3),
                max_load_mw=round(agg.load_max, 3),
                total_load_mw=round(agg.load_sum / agg.events * n_sub, 3),
                min_freq_hz=round(agg.freq_min, 4), max_freq_hz=round(agg.freq_max, 4),
                avg_voltage_kv=round(agg.volt_sum / agg.events, 3)))
        # Windows are aligned, so "closed through" is the last boundary <= watermark.
        closed = math.inf if math.isinf(watermark) else self.window_start(watermark)
        self.emitted_through = max(self.emitted_through, closed)
        return out

    def state(self) -> dict:
        return {
            "open": [[z, s, a.__dict__] for (z, s), a in self.open.items()],
            "emitted_through": self.emitted_through,
            "late": [[z, s, n] for (z, s), n in self.late.items()],
        }

    def restore(self, st: dict) -> None:
        self.open = {(z, s): WindowAgg(**a) for z, s, a in st["open"]}
        self.emitted_through = st["emitted_through"]
        self.late = {(z, s): n for z, s, n in st["late"]}


# ---- anomaly detection ---------------------------------------------------------


@dataclass(frozen=True)
class Anomaly:
    event_id: str
    ts: float
    substation: str
    zone: str
    kind: str  # load_spike | freq_excursion
    value: float
    score: float


class AnomalyDetector:
    """Two detectors:

    * load_spike: per-substation exponentially weighted mean and variance of
      load. A reading more than `z` standard deviations from the mean, after
      a warm-up, is flagged. O(1) memory per substation, no window buffer.
    * freq_excursion: grid frequency outside 60 Hz +- `freq_band`, which is a
      real operational signal (generation and load out of balance).
    """

    def __init__(self, alpha: float = 0.05, z: float = 4.0, warmup: int = 30, freq_band: float = 0.05):
        self.alpha, self.z, self.warmup, self.freq_band = alpha, z, warmup, freq_band
        self.stats: dict[str, list[float]] = {}  # substation -> [mean, var, n]

    def check(self, e: Event) -> list[Anomaly]:
        found = []
        mean, var, n = self.stats.get(e.substation, [e.load_mw, 0.0, 0])
        if n >= self.warmup and var > 0:
            score = abs(e.load_mw - mean) / math.sqrt(var)
            if score > self.z:
                found.append(Anomaly(e.event_id, e.ts, e.substation, e.zone, "load_spike",
                                     e.load_mw, round(score, 2)))
        # Update after scoring so a spike does not hide itself. Spikes are
        # still absorbed slowly, which is the usual EWMA tradeoff.
        diff = e.load_mw - mean
        incr = self.alpha * diff
        mean += incr
        var = (1 - self.alpha) * (var + diff * incr)
        self.stats[e.substation] = [mean, var, n + 1]

        dev = e.freq_hz - NOMINAL_HZ
        if abs(dev) > self.freq_band:
            found.append(Anomaly(e.event_id, e.ts, e.substation, e.zone, "freq_excursion",
                                 e.freq_hz, round(abs(dev) / self.freq_band, 2)))
        return found

    def state(self) -> dict:
        return {"stats": self.stats}

    def restore(self, s: dict) -> None:
        self.stats = {k: list(v) for k, v in s["stats"].items()}
