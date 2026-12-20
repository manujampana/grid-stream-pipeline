"""Checks the streaming results against a batch recount of the raw log.

If exactly-once holds, then for every (zone, window):

    events counted in the window + events marked late == unique events in the raw log

A crash that double-counted or lost anything breaks this equality. For
windows with no late events, the streaming averages must also match the
batch averages exactly.
"""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
from collections import defaultdict
from pathlib import Path


def batch_recount(log_dir: str | Path, window_s: float):
    log_dir = Path(log_dir)
    parts = int((log_dir / "PARTITIONS").read_text())
    seen: set[str] = set()
    total = malformed = dups = 0
    per_window: dict[tuple[str, float], list[float]] = defaultdict(list)
    for p in range(parts):
        with open(log_dir / f"p{p}.log", "rb") as f:
            for line in f:
                if not line.endswith(b"\n"):
                    continue
                total += 1
                try:
                    d = json.loads(line)
                    eid, zone, ts, load = d["event_id"], d["zone"], float(d["ts"]), float(d["load_mw"])
                except (ValueError, KeyError):
                    malformed += 1
                    continue
                if eid in seen:
                    dups += 1
                    continue
                seen.add(eid)
                per_window[(zone, math.floor(ts / window_s) * window_s)].append(load)
    return {"records": total, "malformed": malformed, "duplicates": dups, "unique": len(seen),
            "per_window": per_window}


def verify(log_dir: str, db: str, window_s: float = 60.0, verbose: bool = True) -> bool:
    batch = batch_recount(log_dir, window_s)
    conn = sqlite3.connect(db)
    streamed = {(z, s): (n, avg) for z, s, n, avg in
                conn.execute("SELECT zone, window_start, events, avg_load_mw FROM zone_load_1m")}
    late = {(z, s): n for z, s, n in conn.execute("SELECT zone, window_start, events FROM late_events")}
    m = conn.execute("SELECT duplicates_dropped FROM pipeline_metrics ORDER BY committed_at DESC LIMIT 1").fetchone()
    anomalies = dict(conn.execute("SELECT kind, COUNT(*) FROM anomalies GROUP BY kind").fetchall())
    conn.close()

    mismatches, exact_avg, checked_avg = [], 0, 0
    for key, loads in batch["per_window"].items():
        got = streamed.get(key, (0, None))[0] + late.get(key, 0)
        if got != len(loads):
            mismatches.append((key, len(loads), got))
        if key in streamed and late.get(key, 0) == 0:
            checked_avg += 1
            if abs(streamed[key][1] - round(sum(loads) / len(loads), 3)) < 1e-6:
                exact_avg += 1
    extra = [k for k in set(streamed) | set(late) if k not in batch["per_window"]]
    dup_ok = m is not None and m[0] == batch["duplicates"]
    ok = not mismatches and not extra and dup_ok and exact_avg == checked_avg

    if verbose:
        in_windows = sum(n for n, _ in streamed.values())
        print(f"  raw records in log        {batch['records']:>8}")
        print(f"  malformed (skipped)       {batch['malformed']:>8}")
        print(f"  duplicates                {batch['duplicates']:>8}   pipeline dropped {m[0] if m else '?'}")
        print(f"  unique events             {batch['unique']:>8}")
        print(f"    counted in windows      {in_windows:>8}   across {len(streamed)} zone-windows")
        print(f"    marked late             {sum(late.values()):>8}")
        print(f"  anomalies flagged         {sum(anomalies.values()):>8}   {anomalies}")
        print(f"  window averages exact     {exact_avg:>5}/{checked_avg}")
        if mismatches:
            print(f"  MISMATCHED WINDOWS: {mismatches[:5]}")
        if extra:
            print(f"  WINDOWS WITH NO SOURCE EVENTS: {extra[:5]}")
        print("  RESULT: exactly-once holds" if ok else "  RESULT: FAILED")
    return ok


def main(argv=None) -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", default="data/log")
    ap.add_argument("--db", default="data/grid.db")
    ap.add_argument("--window", type=float, default=60.0)
    a = ap.parse_args(argv)
    raise SystemExit(0 if verify(a.log, a.db, a.window) else 1)


if __name__ == "__main__":
    main()
