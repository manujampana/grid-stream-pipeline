# Grid Stream: real-time telemetry pipeline with exactly-once results

A streaming pipeline for power-grid telemetry. Simulated substations across ERCOT's eight weather zones stream load, frequency and voltage readings. The stream processor:

- turns them into 1-minute zone aggregates on **event time**
- detects load spikes and grid frequency dips as they happen
- writes **exactly-once** results, even if it is killed with `kill -9` mid-stream

```bash
pip install -r requirements.txt
make demo         # about 35 seconds: produce, process, crash, restart, verify
make dashboard    # same demo, plus a live dashboard at http://localhost:8501
```

No Kafka or Docker is needed for the demo. The same code runs on Redpanda (Kafka API) with `make kafka-up`.

## What the demo proves

```
==> kill -9 the processor mid-stream: no shutdown, no final commit
==> restarting the processor: it resumes from its last checkpoint
==> verifying streaming output against a batch recount of the raw log
  raw records in log           29083
  malformed (skipped)              6
  duplicates                     304   pipeline dropped 304
  unique events                28773
    counted in windows         28571   across 80 zone-windows
    marked late                  202
  anomalies flagged             2097   {'freq_excursion': 2064, 'load_spike': 33}
  window averages exact        12/12
  RESULT: exactly-once holds
```

The verifier recounts the raw log in batch and checks one rule for every zone and window:

> events counted in the window + events marked late = unique events in the raw log

A crash that double-counted or lost even one event would break that equality. `window averages exact` checks the windows with no late events: their streaming averages must match the batch averages to the last digit. (Windows that received late events are covered by the count check, since the late events are deliberately left out of their averages.)

## The problems the simulator creates on purpose

| Problem | How often | How the pipeline handles it |
|---|---|---|
| Out-of-order delivery | 9% delayed 2–20 s | Event-time windows with a **watermark** and 30 s allowed lateness |
| Very late events | ~1% delayed 45–150 s | Counted in `late_events` per window, never merged silently |
| Duplicates (producer retries) | ~1% | **Dedup** by `event_id`, with memory bounded by the watermark |
| Malformed records | ~0.02% | Counted and skipped, so a poison message can't crash the stream |
| Load spikes | ~0.08% of readings | Per-substation **EWMA z-score** detector |
| Grid frequency dips | every 3–7 sim minutes | Frequency outside 60 Hz ± 0.05 flagged |

Simulated time runs 30× faster than the wall clock, so 30 seconds of demo covers about 15 minutes of grid time.

## Design

```
 producer ──► partitioned log (4 partitions, keyed by substation) ──► processor ──► SQLite (WAL mode) ──► dashboard
              local files  or  Redpanda/Kafka                          │
                                                       dedup → watermark → tumbling windows → anomalies
                                                                       │
                                     every 1 s: results + operator state + offsets in ONE transaction
```

### How exactly-once works

The log only promises **at-least-once** delivery: after a crash, some events get read again. Exactly-once results come from how the processor commits.

Each checkpoint writes three things in a **single SQLite transaction**:
1. the windows and anomalies produced since the last checkpoint
2. the full operator state: open windows, dedup set, watermarks, detector statistics
3. the consumer offset for each partition

On restart, the processor loads the offsets and the state from the *same* committed instant and replays from there. Anything it processed after that checkpoint was never committed, so reprocessing it can't double count. This is the same idea as Flink's checkpoints or Kafka's transactional consume-and-produce. Offsets live in the sink, not in Kafka, so they can never disagree with the data.

`tests/test_exactly_once.py` puts this under more stress than the demo. It kills the processor at random points, several times per run, and requires the final tables to be **identical** to an uninterrupted run. The test is sensitive: when I deliberately broke state restore, it failed.

### Watermarks

The watermark is the processor's estimate that no events older than a certain time will still arrive. Here it is the **minimum** over partitions of the latest event time seen, minus the allowed lateness.

- **Why the minimum:** with a global maximum, one lagging partition would have its windows closed under it, and its events would all be dropped as late.
- **Idle partitions:** a partition that goes silent would hold the watermark back forever. So a partition idle for 10 seconds of wall time is left out until it speaks again.

A window is emitted **once**, when the watermark passes its end. An event that arrives after its window closed is counted as late.

### Anomaly detection

Each substation keeps an exponentially weighted mean and variance of its load. That's O(1) memory per substation, with no window buffer. A reading more than 4 standard deviations from the mean is flagged, and readings are scored *before* updating the statistics, so a spike can't hide itself.

### Partitioning

Readings are keyed by substation with a stable FNV-1a hash. That guarantees per-substation ordering, the same as Kafka's key-based partitioning. Python's built-in `hash()` is salted per process, so it can't be used here.

## Performance

`make bench` runs the processor over a pre-generated simulated hour (174k records) with checkpointing on:

```
174,494 records in 1.08s -> 162,170 events/s on one core, with checkpoints
```

That's roughly 100 times the simulated grid's event rate, on a single Python process.

## Running on Redpanda (Kafka API)

```bash
make kafka-up      # Redpanda + console + producer + processor + dashboard
```

- dashboard: http://localhost:8501
- Redpanda console (topics, partitions, consumer offsets): http://localhost:8080

The Kafka adapter (`gridstream/kafka_io.py`) uses:
- an **idempotent producer** (`enable.idempotence`)
- a consumer with **auto-commit disabled** that assigns partitions and seeks to the offsets stored in the checkpoint

## Tests

```bash
make test
```

- **Operators:** the min-across-partitions watermark, idle-partition handling, windows that emit exactly once, late-event accounting, aggregate math, bounded dedup memory, both anomaly detectors, stable partitioning, and state round-trips.
- **Exactly-once:** an uninterrupted run matches the batch recount, and three randomized crash schedules give output identical to an uninterrupted run.

CI runs lint, tests, and the full crash-and-verify demo on every push.

## Layout

```
gridstream/
  producer.py    grid simulator: diurnal load, spikes, frequency dips, jitter, duplicates
  log.py         partitioned append-only log with byte offsets (local Kafka stand-in)
  kafka_io.py    Redpanda/Kafka producer and consumer
  operators.py   watermarks, dedup, tumbling windows, anomaly detection
  processor.py   main loop and checkpointing
  sink.py        SQLite tables and the atomic checkpoint transaction
  verify.py      batch recount and exactly-once check
  demo.py        the one-command demo
dashboard/app.py live Streamlit dashboard
```

## What I'd add next

- Sliding and session windows next to the tumbling ones.
- A Parquet or Iceberg sink for the warehouse side, with the same checkpoint protocol.
- Scaling out across processors: one processor per partition group, with each partition's state keyed so it can move between processors.

## License

MIT
