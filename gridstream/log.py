"""A partitioned append-only log on local disk, with Kafka's semantics.

Each partition is a file of newline-delimited records, and a record's offset
is its byte position. That is enough to show what matters about Kafka:
ordering per partition, consumers tracking their own offsets, and replay
from any offset. Use --broker kafka to run the same pipeline on Redpanda or
Kafka instead.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from .events import partition_for


@dataclass(frozen=True)
class Record:
    partition: int
    offset: int  # position of this record
    next_offset: int  # where to resume after consuming it
    value: bytes


class LocalLogProducer:
    def __init__(self, directory: str | Path, partitions: int):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.partitions = partitions
        (self.dir / "PARTITIONS").write_text(str(partitions))
        self._files = [open(self.dir / f"p{p}.log", "ab") for p in range(partitions)]

    def send(self, key: str, value: str) -> None:
        if "\n" in value:
            raise ValueError("records must not contain newlines")
        f = self._files[partition_for(key, self.partitions)]
        # One write per record; the OS append is atomic for small writes,
        # and readers only consume complete lines.
        f.write(value.encode() + b"\n")

    def flush(self) -> None:
        for f in self._files:
            f.flush()

    def close(self) -> None:
        self.flush()
        for f in self._files:
            f.close()


class LocalLogConsumer:
    """Reads partitions round-robin from given offsets. Deterministic: for a
    fixed log, the same starting offsets always yield the same sequence of
    batches. The exactly-once tests rely on that."""

    def __init__(self, directory: str | Path, offsets: dict[int, int] | None = None,
                 batch_per_partition: int = 500):
        self.dir = Path(directory)
        self.partitions = int((self.dir / "PARTITIONS").read_text())
        self.offsets = {p: 0 for p in range(self.partitions)}
        self.offsets.update(offsets or {})
        self.batch = batch_per_partition
        self._files = {p: open(self.dir / f"p{p}.log", "rb") for p in range(self.partitions)}

    def poll(self) -> list[Record]:
        out: list[Record] = []
        for p in range(self.partitions):
            f = self._files[p]
            f.seek(self.offsets[p])
            for _ in range(self.batch):
                pos = f.tell()
                line = f.readline()
                if not line.endswith(b"\n"):
                    break  # nothing yet, or a record still being written
                out.append(Record(p, pos, pos + len(line), line.rstrip(b"\n")))
                self.offsets[p] = pos + len(line)
        return out

    def end_offsets(self) -> dict[int, int]:
        return {p: os.path.getsize(self.dir / f"p{p}.log") for p in range(self.partitions)}

    def lag(self) -> int:
        """Bytes not yet consumed across partitions (a proxy for consumer lag)."""
        ends = self.end_offsets()
        return sum(max(0, ends[p] - self.offsets[p]) for p in ends)

    def close(self) -> None:
        for f in self._files.values():
            f.close()
