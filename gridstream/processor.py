"""The stream processor: consume, dedup, window, detect, checkpoint.

  python -m gridstream.processor --log data/log --db data/grid.db
"""

from __future__ import annotations

import argparse
import math
import signal
import time
from dataclasses import dataclass, field
from pathlib import Path

from .events import Event
from .log import LocalLogConsumer
from .operators import Anomaly, AnomalyDetector, Deduper, TumblingWindows, Watermarks, WindowResult
from .sink import SQLiteSink


@dataclass
class Config:
    window_s: float = 60.0  # tumbling window size (event time)
    allowed_lateness_s: float = 30.0  # how out-of-order events may be
    checkpoint_every_s: float = 1.0  # wall time between commits
    checkpoint_every_n: int = 20_000  # or after this many events
    idle_partition_s: float | None = 10.0


@dataclass
class Counters:
    processed: int = 0
    malformed: int = 0
    anomalies: int = 0


@dataclass
class Pending:
    """Outputs produced since the last commit. Discarded if we crash."""
    windows: list[WindowResult] = field(default_factory=list)
    anomalies: list[Anomaly] = field(default_factory=list)


class Processor:
    def __init__(self, consumer_factory, sink: SQLiteSink, partitions: int, cfg: Config,
                 clock=time.time):
        self.cfg, self.sink, self.clock = cfg, sink, clock
        self.watermarks = Watermarks(partitions, cfg.allowed_lateness_s, cfg.idle_partition_s)
        # Remember ids long enough to catch producer retries, which arrive
        # well within the lateness bound.
        self.dedup = Deduper(horizon=2 * cfg.allowed_lateness_s + cfg.window_s)
        self.windows = TumblingWindows(cfg.window_s)
        self.detector = AnomalyDetector()
        self.counters = Counters()
        self.pending = Pending()

        offsets, state = sink.load_checkpoint()
        if state is not None:
            self._restore(state)
        self.consumer = consumer_factory(offsets)
        self.restored_from_checkpoint = state is not None
        self._last_commit = self.clock()
        self._since_commit = 0
        self._rate_mark = (self.clock(), self.counters.processed)

    # ---- state ----------------------------------------------------------

    def _state(self) -> dict:
        return {
            "watermarks": self.watermarks.state(),
            "dedup": self.dedup.state(),
            "windows": self.windows.state(),
            "detector": self.detector.state(),
            "counters": self.counters.__dict__,
        }

    def _restore(self, s: dict) -> None:
        self.watermarks.restore(s["watermarks"], self.clock())
        self.dedup.restore(s["dedup"])
        self.windows.restore(s["windows"])
        self.detector.restore(s["detector"])
        self.counters = Counters(**s["counters"])

    # ---- processing -----------------------------------------------------

    def process_batch(self, records) -> None:
        wall = self.clock()
        for r in records:
            try:
                e = Event.from_json(r.value)
            except (ValueError, KeyError):
                self.counters.malformed += 1  # poison message: count it and move on
                continue
            self.watermarks.observe(r.partition, e.ts, wall)
            self.counters.processed += 1
            self._since_commit += 1
            if self.dedup.is_duplicate(e):
                continue
            if self.windows.add(e):
                found = self.detector.check(e)
                self.pending.anomalies.extend(found)
                self.counters.anomalies += len(found)
        self.pending.windows.extend(self.windows.close_until(self.watermarks.current(wall)))

    def maybe_commit(self, force: bool = False) -> bool:
        now = self.clock()
        due = (now - self._last_commit >= self.cfg.checkpoint_every_s
               or self._since_commit >= self.cfg.checkpoint_every_n)
        if not (force or due):
            return False
        wm = self.watermarks.current(now)
        self.dedup.prune(wm)
        t0, n0 = self._rate_mark
        rate = (self.counters.processed - n0) / max(now - t0, 1e-6)
        self.sink.commit(
            self.pending.windows, self.pending.anomalies, self.windows.late,
            dict(self.consumer.offsets), self._state(),
            {"processed": self.counters.processed, "duplicates": self.dedup.dropped,
             "late": sum(self.windows.late.values()), "watermark": wm if math.isfinite(wm) else None,
             "lag": self.consumer.lag(), "rate": round(rate, 1)})
        self.pending = Pending()
        self._last_commit, self._since_commit = now, 0
        self._rate_mark = (now, self.counters.processed)
        return True

    def flush_all(self) -> None:
        """End of stream: close every open window and commit."""
        self.watermarks.forced = math.inf
        self.pending.windows.extend(self.windows.close_until(math.inf))
        self.maybe_commit(force=True)

    def run(self, stop, drain_marker: Path | None = None, idle_exit_s: float = 3.0) -> None:
        """Loop until stop() is true. With a drain marker (written by the
        producer when it finishes), exit cleanly once the log is drained."""
        idle_since = None
        while not stop():
            batch = self.consumer.poll()
            if batch:
                self.process_batch(batch)
                idle_since = None
            else:
                idle_since = idle_since or self.clock()
                if drain_marker and drain_marker.exists() and self.clock() - idle_since > idle_exit_s:
                    self.flush_all()
                    return
                time.sleep(0.05)
            self.maybe_commit()
        self.maybe_commit(force=True)  # clean shutdown


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description="grid telemetry stream processor")
    ap.add_argument("--broker", choices=["local", "kafka"], default="local")
    ap.add_argument("--log", default="data/log", help="local log directory")
    ap.add_argument("--bootstrap", default="localhost:19092")
    ap.add_argument("--topic", default="grid.telemetry")
    ap.add_argument("--db", default="data/grid.db")
    ap.add_argument("--window", type=float, default=60.0)
    ap.add_argument("--lateness", type=float, default=30.0)
    ap.add_argument("--drain", action="store_true",
                    help="exit after the producer finishes and the log is drained (local broker)")
    args = ap.parse_args(argv)

    sink = SQLiteSink(args.db)
    cfg = Config(window_s=args.window, allowed_lateness_s=args.lateness)
    if args.broker == "local":
        partitions = int((Path(args.log) / "PARTITIONS").read_text())

        def factory(offsets):
            return LocalLogConsumer(args.log, offsets)
        marker = Path(args.log) / "DONE" if args.drain else None
    else:
        from .kafka_io import KafkaConsumer
        probe = KafkaConsumer(args.bootstrap, args.topic)
        partitions = probe.partitions
        probe.close()

        def factory(offsets):
            return KafkaConsumer(args.bootstrap, args.topic, offsets)
        marker = None

    proc = Processor(factory, sink, partitions, cfg)
    print(f"processor started ({'resumed from checkpoint' if proc.restored_from_checkpoint else 'fresh'}, "
          f"{partitions} partitions, {cfg.window_s:.0f}s windows, {cfg.allowed_lateness_s:.0f}s lateness)",
          flush=True)
    stopping = False

    def on_signal(*_):
        nonlocal stopping
        stopping = True
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    proc.run(lambda: stopping, drain_marker=marker)
    c = proc.counters
    print(f"processor stopped: {c.processed} events, {proc.dedup.dropped} duplicates dropped, "
          f"{sum(proc.windows.late.values())} late, {c.anomalies} anomalies", flush=True)
    sink.close()


if __name__ == "__main__":
    main()
