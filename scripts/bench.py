"""Processor throughput on a pre-generated log (no producer in the loop).

  python scripts/bench.py 3600     # one simulated hour
"""

import os
import pathlib
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from gridstream.log import LocalLogConsumer  # noqa: E402
from gridstream.processor import Config, Processor  # noqa: E402
from gridstream.producer import generate_log  # noqa: E402
from gridstream.sink import SQLiteSink  # noqa: E402


def main() -> None:
    sim_seconds = float(sys.argv[1]) if len(sys.argv) > 1 else 3600
    d = pathlib.Path(tempfile.mkdtemp())
    n = generate_log(str(d / "log"), sim_seconds=sim_seconds, per_zone=12, seed=3)
    sink = SQLiteSink(d / "bench.db")
    p = Processor(lambda o: LocalLogConsumer(d / "log", o, batch_per_partition=2000), sink, 4, Config())
    start = time.perf_counter()
    while batch := p.consumer.poll():
        p.process_batch(batch)
        p.maybe_commit()
    p.flush_all()
    dt = time.perf_counter() - start
    print(f"{n:,} records in {dt:.2f}s -> {n / dt:,.0f} events/s on one core, with checkpoints")


if __name__ == "__main__":
    main()
