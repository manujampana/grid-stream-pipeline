import math

from gridstream.events import Event, partition_for
from gridstream.operators import AnomalyDetector, Deduper, TumblingWindows, Watermarks


def ev(i, ts, zone="NORTH", sub="NOR-000", load=100.0, freq=60.0):
    return Event(f"e{i}", sub, zone, ts, load, freq, 138.0)


def test_watermark_is_min_across_partitions():
    w = Watermarks(partitions=2, allowed_lateness=10, idle_after=None)
    w.observe(0, 100, wall=0)
    assert w.current(0) == -math.inf  # partition 1 has not reported
    w.observe(1, 50, wall=0)
    assert w.current(0) == 40  # held back by the slow partition
    w.observe(1, 200, wall=0)
    assert w.current(0) == 90


def test_idle_partition_stops_holding_back_watermark():
    w = Watermarks(partitions=2, allowed_lateness=0, idle_after=5)
    w.observe(0, 100, wall=0)
    w.observe(1, 10, wall=0)
    assert w.current(1) == 10
    w.observe(0, 300, wall=20)  # partition 1 silent for 20s
    assert w.current(20) == 300


def test_windows_emit_once_and_count_late_events():
    tw = TumblingWindows(60)
    assert tw.add(ev(1, 10))
    assert tw.add(ev(2, 59.9))
    assert tw.add(ev(3, 61))
    out = tw.close_until(60)  # watermark reaches end of first window
    assert [(r.window_start, r.events) for r in out] == [(0, 2)]
    assert tw.close_until(60) == []  # never emitted twice
    assert not tw.add(ev(4, 30))  # first window already closed: late
    assert tw.late == {("NORTH", 0): 1}
    assert tw.add(ev(5, 70))  # second window still open
    assert [(r.window_start, r.events) for r in tw.close_until(math.inf)] == [(60, 2)]


def test_window_aggregates():
    tw = TumblingWindows(60)
    tw.add(ev(1, 1, sub="A", load=100, freq=59.98))
    tw.add(ev(2, 2, sub="B", load=300, freq=60.01))
    tw.add(ev(3, 3, sub="A", load=200, freq=60.00))
    r = tw.close_until(math.inf)[0]
    assert r.events == 3 and r.substations == 2
    assert r.avg_load_mw == 200 and r.max_load_mw == 300 and r.total_load_mw == 400
    assert r.min_freq_hz == 59.98 and r.max_freq_hz == 60.01


def test_dedup_and_bounded_memory():
    d = Deduper(horizon=10)
    assert not d.is_duplicate(ev(1, 5))
    assert d.is_duplicate(ev(1, 5))
    assert not d.is_duplicate(ev(2, 100))
    d.prune(watermark=50)
    assert set(d.seen) == {"e2"} and d.dropped == 1


def test_anomaly_detector_flags_spike_and_frequency_dip():
    det = AnomalyDetector(warmup=20)
    found = []
    for i in range(100):
        found += det.check(ev(i, i, load=100 + (i % 5) * 0.5))
    assert found == []
    spike = det.check(ev(999, 101, load=180))
    assert [a.kind for a in spike] == ["load_spike"]
    dip = det.check(ev(1000, 102, load=100, freq=59.90))
    assert [a.kind for a in dip] == ["freq_excursion"]


def test_partitioning_is_stable():
    assert partition_for("NOR-001", 4) == partition_for("NOR-001", 4)
    assert len({partition_for(f"S-{i}", 4) for i in range(100)}) == 4


def test_state_round_trip():
    tw = TumblingWindows(60)
    for i in range(5):
        tw.add(ev(i, i * 7))
    tw.close_until(30)
    restored = TumblingWindows(60)
    import json
    restored.restore(json.loads(json.dumps(tw.state())))
    assert restored.close_until(math.inf) == tw.close_until(math.inf)
