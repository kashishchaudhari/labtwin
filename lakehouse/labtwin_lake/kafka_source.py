"""Kafka/Redpanda source with the same interface as LogSource.

Position = {"topic:partition": next offset}. The lake's checkpoint is the source of
truth: on start the consumer assigns partitions at the checkpointed offsets, not at
the group's committed offsets. Offsets are also committed to the broker after each
lake commit, but only so that consumer lag shows up in standard tooling.
"""
from __future__ import annotations

import json
import time
from collections.abc import Iterator
from pathlib import Path

from confluent_kafka import OFFSET_BEGINNING, Consumer as KConsumer, KafkaError, KafkaException, TopicPartition

TOPICS = json.loads((Path(__file__).resolve().parents[2] / "contracts" / "topics.json").read_text())["topics"]


class KafkaSource:
    initial_position: dict = {}

    def __init__(self, bootstrap: str, group: str = "labtwin-lake", prefix: str = "", topics=None, poll_s: float = 0.25,
                 max_wait_s: float = 0.2, wait_for_topics_s: float = 0.0):
        self.bootstrap, self.group, self.prefix = bootstrap, group, prefix
        self.topics = [prefix + t for t in (topics or TOPICS)]
        self.poll_s = poll_s
        self.max_wait_s = max_wait_s
        self.wait_for_topics_s = wait_for_topics_s  # micro-batch trigger: max_lines reached OR this long since the first line
        self.identity = f"kafka://{bootstrap}/{prefix}*?group={group}"
        self.last_meta: list[int] = []  # broker append time (ms) of each line in the last batch
        self._c = None

    def _open(self, position: dict) -> None:
        self._c = KConsumer({
            "bootstrap.servers": self.bootstrap, "group.id": self.group,
            "enable.auto.commit": False, "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest", "fetch.wait.max.ms": 50,
        })
        deadline = time.monotonic() + self.wait_for_topics_s
        while True:  # producers create the topics; give them a moment on a fresh broker
            md = self._c.list_topics(timeout=10)
            missing = [t for t in self.topics if t not in md.topics or md.topics[t].error is not None]
            if not missing:
                break
            if time.monotonic() > deadline:
                raise KafkaException(f"topics {missing} not found on {self.bootstrap}")
            time.sleep(0.5)
        parts = []
        for t in self.topics:
            for p in md.topics[t].partitions:
                parts.append(TopicPartition(t, p, position.get(f"{t}:{p}", OFFSET_BEGINNING)))
        self._c.assign(parts)

    def batches(self, position: dict, max_lines: int) -> Iterator[tuple[list[str], dict]]:
        if self._c is None:
            self._open(position)
        pos = dict(position)
        while True:
            lines, meta = [], []
            started = None
            while len(lines) < max_lines and (started is None or time.monotonic() - started < self.max_wait_s):
                timeout = self.poll_s if started is None else max(0.0, min(self.poll_s, self.max_wait_s - (time.monotonic() - started)))
                msgs = self._c.consume(num_messages=min(max_lines - len(lines), 10_000), timeout=timeout)
                if msgs and started is None:
                    started = time.monotonic()
                if not msgs:
                    break  # caught up with the broker
                for m in msgs:
                    if m.error():
                        if m.error().code() == KafkaError._PARTITION_EOF:
                            continue
                        raise KafkaException(m.error())
                    lines.append(m.value().decode("utf-8"))
                    meta.append(m.timestamp()[1])
                    pos[f"{m.topic()}:{m.partition()}"] = m.offset() + 1
            if not lines:
                return
            self.last_meta = meta
            yield lines, dict(pos)
            # resumed => the lake committed this batch; mirror it to the broker for lag tooling
            self._c.commit(offsets=[TopicPartition(k.rsplit(":", 1)[0], int(k.rsplit(":", 1)[1]), v) for k, v in pos.items()],
                           asynchronous=True)

    def end_offsets(self) -> dict:
        if self._c is None:
            self._open({})
        out = {}
        for tp in self._c.assignment():
            lo, hi = self._c.get_watermark_offsets(tp, timeout=10)
            out[f"{tp.topic}:{tp.partition}"] = hi
        return out

    def close(self) -> None:
        if self._c is not None:
            self._c.close()
            self._c = None
