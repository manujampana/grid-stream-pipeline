"""SQLite sink. Results, operator state and consumer offsets are committed
in ONE transaction.

This is what turns at-least-once delivery into exactly-once results. After
a crash the processor restarts from the offsets in the last committed
checkpoint, with the operator state from that same instant. Anything
processed after that checkpoint was never committed, so re-processing it
cannot double count. The same idea is behind Flink checkpoints and Kafka
transactions. Offsets live in the sink, not in Kafka, so they can never
disagree with the data.

SQLite in WAL mode lets the dashboard read while the processor writes.
"""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Iterable
from pathlib import Path

from .operators import Anomaly, WindowResult

SCHEMA = """
CREATE TABLE IF NOT EXISTS zone_load_1m (
    zone TEXT NOT NULL,
    window_start REAL NOT NULL,
    window_end REAL NOT NULL,
    events INTEGER NOT NULL,
    substations INTEGER NOT NULL,
    avg_load_mw REAL, max_load_mw REAL, total_load_mw REAL,
    min_freq_hz REAL, max_freq_hz REAL, avg_voltage_kv REAL,
    PRIMARY KEY (zone, window_start)
);
CREATE TABLE IF NOT EXISTS anomalies (
    event_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    ts REAL NOT NULL, substation TEXT, zone TEXT, value REAL, score REAL,
    PRIMARY KEY (event_id, kind)
);
CREATE TABLE IF NOT EXISTS late_events (
    zone TEXT NOT NULL, window_start REAL NOT NULL, events INTEGER NOT NULL,
    PRIMARY KEY (zone, window_start)
);
CREATE TABLE IF NOT EXISTS checkpoint (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    offsets TEXT NOT NULL,
    state TEXT NOT NULL,
    committed_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    committed_at REAL PRIMARY KEY,
    events_processed INTEGER, duplicates_dropped INTEGER, late_events INTEGER,
    watermark REAL, lag_bytes INTEGER, events_per_sec REAL
);
"""


class SQLiteSink:
    def __init__(self, path: str | Path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(path), isolation_level=None)  # explicit transactions
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")  # a commit is on disk
        self.conn.executescript(SCHEMA)

    def load_checkpoint(self) -> tuple[dict[int, int], dict | None]:
        row = self.conn.execute("SELECT offsets, state FROM checkpoint WHERE id = 1").fetchone()
        if row is None:
            return {}, None
        return {int(k): v for k, v in json.loads(row[0]).items()}, json.loads(row[1])

    def commit(self, windows: Iterable[WindowResult], anomalies: Iterable[Anomaly],
               late: dict[tuple[str, float], int], offsets: dict[int, int], state: dict,
               metrics: dict) -> None:
        c = self.conn
        c.execute("BEGIN IMMEDIATE")
        try:
            # Upserts are idempotent anyway, so even a bug that replayed a
            # committed window would overwrite it with the same values.
            c.executemany(
                "INSERT OR REPLACE INTO zone_load_1m VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                [(w.zone, w.window_start, w.window_end, w.events, w.substations, w.avg_load_mw,
                  w.max_load_mw, w.total_load_mw, w.min_freq_hz, w.max_freq_hz, w.avg_voltage_kv)
                 for w in windows])
            c.executemany(
                "INSERT OR IGNORE INTO anomalies VALUES (?,?,?,?,?,?,?)",
                [(a.event_id, a.kind, a.ts, a.substation, a.zone, a.value, a.score) for a in anomalies])
            # Late counts are cumulative operator state, so write the totals.
            c.executemany("INSERT OR REPLACE INTO late_events VALUES (?,?,?)",
                          [(z, s, n) for (z, s), n in late.items()])
            c.execute("INSERT OR REPLACE INTO checkpoint VALUES (1, ?, ?, ?)",
                      (json.dumps(offsets), json.dumps(state), time.time()))
            c.execute("INSERT OR REPLACE INTO pipeline_metrics VALUES (?,?,?,?,?,?,?)",
                      (time.time(), metrics["processed"], metrics["duplicates"], metrics["late"],
                       metrics["watermark"], metrics["lag"], metrics["rate"]))
            c.execute("COMMIT")
        except BaseException:
            c.execute("ROLLBACK")
            raise

    def close(self) -> None:
        self.conn.close()
