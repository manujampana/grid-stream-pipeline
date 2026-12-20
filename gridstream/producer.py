"""Simulated substation telemetry, with the problems real streams have.

  python -m gridstream.producer --log data/log --duration 30

Each substation reports load, frequency and voltage every few seconds of
*simulated* time, which runs faster than the wall clock, so a 30-second demo
covers about 15 minutes of grid time. On purpose, the stream contains:

  * out-of-order delivery (network jitter): most readings arrive within 2s,
    some within 20s, and about 1% arrive far too late to be counted
  * duplicates (producer retries)
  * malformed records (poison messages)
  * load spikes at random substations
  * grid-wide frequency dips, like a generator tripping offline
"""

from __future__ import annotations

import argparse
import heapq
import math
import random
import time
import uuid
from pathlib import Path

from .events import ZONES, Event
from .log import LocalLogProducer

START_TS = 1784091600.0  # 2026-07-15 00:00 US Central: summer peak season


class GridSimulator:
    def __init__(self, per_zone: int = 12, interval_s: float = 2.0, seed: int = 7,
                 late_frac: float = 0.01, dup_frac: float = 0.01, malformed_frac: float = 0.0002):
        self.rng = random.Random(seed)
        self.interval = interval_s
        self.late_frac, self.dup_frac, self.malformed_frac = late_frac, dup_frac, malformed_frac
        self.subs = []
        for z in ZONES:
            for i in range(per_zone):
                base = self.rng.uniform(40, 400) * (1.6 if z in ("NORTH_CENTRAL", "COAST") else 1.0)
                self.subs.append((f"{z[:3]}-{i:03d}", z, base, self.rng.uniform(0, interval_s)))
        self.t = START_TS
        self.next_dip = START_TS + self.rng.uniform(120, 300)
        self.dip_until = -1.0
        self._uid = uuid.UUID(int=self.rng.getrandbits(128))
        self._n = 0

    def _id(self) -> str:
        self._n += 1
        return f"{self._uid.hex[:8]}-{self._n:09d}"

    def step(self, dt: float) -> list[tuple[float, str, str]]:
        """Advance simulated time by dt. Returns (deliver_at, key, payload)."""
        out = []
        t0, self.t = self.t, self.t + dt
        if self.t >= self.next_dip:
            self.dip_until = self.next_dip + self.rng.uniform(10, 30)
            self.next_dip += self.rng.uniform(180, 420)
        for name, zone, base, phase in self.subs:
            # Readings for this substation at phase + k * interval within (t0, t].
            k = math.floor((t0 - START_TS - phase) / self.interval) + 1
            while (ts := START_TS + phase + k * self.interval) <= self.t:
                k += 1
                out.extend(self._reading(name, zone, base, ts))
        return out

    def _reading(self, name, zone, base, ts):
        r = self.rng
        hour = ((ts - START_TS) / 3600) % 24
        daily = 0.75 + 0.35 * math.exp(-((hour - 17) ** 2) / 18)  # evening peak
        load = base * daily * r.gauss(1, 0.02)
        if r.random() < 0.0008:
            load *= r.uniform(1.8, 2.6)  # spike
        freq = 60 + r.gauss(0, 0.008)
        if ts < self.dip_until:
            freq -= r.uniform(0.06, 0.12)
        e = Event(self._id(), name, zone, round(ts, 3), round(load, 3), round(freq, 4),
                  round(r.gauss(138, 1.2), 2))
        u = r.random()
        if u < self.late_frac:
            delay = r.uniform(45, 150)  # beyond the 30s lateness bound
        elif u < 0.10:
            delay = r.uniform(2, 20)
        else:
            delay = r.uniform(0, 2)
        payload = e.to_json()
        if r.random() < self.malformed_frac:
            payload = '{"event_id": "broken", "ts": "not-a-number"'
        msgs = [(ts + delay, name, payload)]
        if r.random() < self.dup_frac:
            msgs.append((ts + delay + r.uniform(0, 3), name, payload))  # retry duplicate
        return msgs


def run(log_dir: str, duration_s: float, speed: float, per_zone: int, seed: int,
        producer=None) -> int:
    sim = GridSimulator(per_zone=per_zone, seed=seed)
    prod = producer or LocalLogProducer(log_dir, partitions=4)
    outbox: list[tuple[float, int, str, str]] = []  # min-heap on delivery time
    seq = sent = 0
    wall0 = last = time.monotonic()
    while True:
        now = time.monotonic()
        finished = now - wall0 >= duration_s
        dt = (now - last) * speed
        last = now
        if not finished:
            for deliver_at, key, payload in sim.step(dt):
                seq += 1
                heapq.heappush(outbox, (deliver_at, seq, key, payload))
        horizon = math.inf if finished else sim.t
        while outbox and outbox[0][0] <= horizon:
            _, _, key, payload = heapq.heappop(outbox)
            prod.send(key, payload)
            sent += 1
        prod.flush()
        if finished:
            break
        time.sleep(0.05)
    prod.close()
    return sent


def generate_log(log_dir: str, sim_seconds: float, per_zone: int = 4, seed: int = 7,
                 step_s: float = 1.0) -> int:
    """Write a log offline, as fast as possible, with the same delivery order
    the live producer would use. Used by the tests."""
    sim = GridSimulator(per_zone=per_zone, seed=seed)
    prod = LocalLogProducer(log_dir, partitions=4)
    outbox: list[tuple[float, int, str, str]] = []
    seq = sent = 0
    end = sim.t + sim_seconds
    while sim.t < end:
        for deliver_at, key, payload in sim.step(step_s):
            seq += 1
            heapq.heappush(outbox, (deliver_at, seq, key, payload))
        while outbox and outbox[0][0] <= sim.t:
            prod.send(*heapq.heappop(outbox)[2:])
            sent += 1
    while outbox:
        prod.send(*heapq.heappop(outbox)[2:])
        sent += 1
    prod.close()
    return sent


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="simulated grid telemetry producer")
    ap.add_argument("--broker", choices=["local", "kafka"], default="local")
    ap.add_argument("--log", default="data/log")
    ap.add_argument("--bootstrap", default="localhost:19092")
    ap.add_argument("--topic", default="grid.telemetry")
    ap.add_argument("--duration", type=float, default=30, help="wall-clock seconds to run")
    ap.add_argument("--speed", type=float, default=30, help="simulated seconds per wall second")
    ap.add_argument("--per-zone", type=int, default=12, help="substations per weather zone")
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args(argv)

    producer = None
    if args.broker == "kafka":
        from .kafka_io import KafkaProducer
        producer = KafkaProducer(args.bootstrap, args.topic, partitions=4)
    else:
        (Path(args.log) / "DONE").unlink(missing_ok=True)
    print(f"producing for {args.duration:.0f}s at {args.speed:.0f}x "
          f"({args.per_zone * len(ZONES)} substations)", flush=True)
    n = run(args.log, args.duration, args.speed, args.per_zone, args.seed, producer)
    if args.broker == "local":
        (Path(args.log) / "DONE").write_text(str(n))
    print(f"producer done: {n} records", flush=True)


if __name__ == "__main__":
    main()
