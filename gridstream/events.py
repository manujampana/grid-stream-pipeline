"""The telemetry event and its wire format."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass

# ERCOT's eight weather zones. Substations are simulated, not real.
ZONES = ["COAST", "EAST", "FAR_WEST", "NORTH", "NORTH_CENTRAL", "SOUTH", "SOUTH_CENTRAL", "WEST"]

NOMINAL_HZ = 60.0


@dataclass(frozen=True)
class Event:
    event_id: str
    substation: str
    zone: str
    ts: float  # event time: when the reading was taken (epoch seconds)
    load_mw: float
    freq_hz: float
    voltage_kv: float

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"))

    @staticmethod
    def from_json(raw: str | bytes) -> Event:
        d = json.loads(raw)
        return Event(
            event_id=str(d["event_id"]),
            substation=str(d["substation"]),
            zone=str(d["zone"]),
            ts=float(d["ts"]),
            load_mw=float(d["load_mw"]),
            freq_hz=float(d["freq_hz"]),
            voltage_kv=float(d["voltage_kv"]),
        )


def partition_for(key: str, partitions: int) -> int:
    """Stable hash partitioning (Python's hash() is salted per process)."""
    h = 2166136261
    for ch in key.encode():
        h = ((h ^ ch) * 16777619) & 0xFFFFFFFF  # FNV-1a
    return h % partitions
