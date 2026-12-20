"""Crash the processor at random points; the output must be identical to an
uninterrupted run."""

import random
import sqlite3

import pytest

from gridstream.log import LocalLogConsumer
from gridstream.processor import Config, Processor
from gridstream.producer import generate_log
from gridstream.sink import SQLiteSink
from gridstream.verify import verify


@pytest.fixture(scope="module")
def log_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("log")
    generate_log(str(d), sim_seconds=900, per_zone=4, seed=11)
    return d


def cfg():
    # Commit on event count only, and no wall-clock idle detection, so the
    # run is a pure function of the log.
    return Config(checkpoint_every_s=1e9, checkpoint_every_n=700, idle_partition_s=None)


def make(log_dir, db):
    sink = SQLiteSink(db)
    return Processor(lambda off: LocalLogConsumer(log_dir, off, batch_per_partition=100),
                     sink, 4, cfg(), clock=lambda: 0.0), sink


def drain(p):
    while batch := p.consumer.poll():
        p.process_batch(batch)
        p.maybe_commit()
    p.flush_all()


def dump(db):
    c = sqlite3.connect(db)
    out = {t: sorted(c.execute(f"SELECT * FROM {t}").fetchall())
           for t in ("zone_load_1m", "anomalies", "late_events")}
    c.close()
    return out


def test_uninterrupted_run_matches_batch_recount(log_dir, tmp_path):
    p, sink = make(log_dir, tmp_path / "a.db")
    drain(p)
    sink.close()
    assert verify(str(log_dir), str(tmp_path / "a.db"), verbose=False)


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_random_crashes_give_identical_output(log_dir, tmp_path, seed):
    ref, sink = make(log_dir, tmp_path / "ref.db")
    drain(ref)
    sink.close()

    rng = random.Random(seed)
    db = tmp_path / "crashy.db"
    crashes = 0
    while True:
        p, sink = make(log_dir, db)
        polls = rng.randint(1, 8)
        finished = False
        for _ in range(polls):
            batch = p.consumer.poll()
            if not batch:
                finished = True
                break
            p.process_batch(batch)
            p.maybe_commit()
        if finished:
            p.flush_all()
            sink.close()
            break
        # Crash: drop everything since the last commit, no shutdown hook.
        sink.close()
        crashes += 1

    assert crashes >= 3
    assert dump(db) == dump(tmp_path / "ref.db")
    assert verify(str(log_dir), str(db), verbose=False)
