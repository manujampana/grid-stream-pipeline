"""Kafka / Redpanda adapters with the same interface as the local log.

Offsets are stored in the sink's checkpoint, never committed to Kafka, so
the consumer assigns partitions explicitly and seeks to them on start.
"""

from __future__ import annotations

from .log import Record


class KafkaProducer:
    def __init__(self, bootstrap: str, topic: str, partitions: int):
        from confluent_kafka import Producer
        from confluent_kafka.admin import AdminClient, NewTopic

        admin = AdminClient({"bootstrap.servers": bootstrap})
        if topic not in admin.list_topics(timeout=10).topics:
            admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic].result()
        # Idempotent producer: the broker drops retried duplicates per partition.
        self.p = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                           "linger.ms": 5, "compression.type": "lz4"})
        self.topic = topic

    def send(self, key: str, value: str) -> None:
        while True:
            try:
                self.p.produce(self.topic, key=key.encode(), value=value.encode())
                break
            except BufferError:
                self.p.poll(0.05)  # local queue full: let deliveries drain
        self.p.poll(0)

    def flush(self) -> None:
        self.p.flush(10)

    def close(self) -> None:
        self.flush()


class KafkaConsumer:
    def __init__(self, bootstrap: str, topic: str, offsets: dict[int, int] | None = None,
                 batch: int = 2000):
        from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

        self.c = Consumer({"bootstrap.servers": bootstrap, "group.id": "gridstream",
                           "enable.auto.commit": False, "auto.offset.reset": "earliest"})
        meta = self.c.list_topics(topic, timeout=10).topics[topic]
        self.partitions = len(meta.partitions)
        self.offsets = {p: OFFSET_BEGINNING for p in range(self.partitions)}
        self.offsets.update(offsets or {})
        self.c.assign([TopicPartition(topic, p, o) for p, o in self.offsets.items()])
        self.topic, self.batch = topic, batch
        self._tp = TopicPartition

    def poll(self) -> list[Record]:
        out = []
        for m in self.c.consume(num_messages=self.batch, timeout=0.5):
            if m.error():
                continue
            p, o = m.partition(), m.offset()
            out.append(Record(p, o, o + 1, m.value()))
            self.offsets[p] = o + 1
        return out

    def lag(self) -> int:
        total = 0
        for p, o in self.offsets.items():
            _, high = self.c.get_watermark_offsets(self._tp(self.topic, p), timeout=2)
            total += max(0, high - max(o, 0))
        return total

    def close(self) -> None:
        self.c.close()
