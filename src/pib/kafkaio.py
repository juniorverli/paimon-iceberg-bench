"""Replay a recorded change stream into Kafka at a controlled rate, with freshness markers."""

from __future__ import annotations

import json
import threading
import time
from pathlib import Path

from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from . import config


def topic(run_tag: str, table: str) -> str:
    return f"pib.{run_tag}.{table}"


def create_topics(run_tag: str) -> None:
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    fs = admin.create_topics([NewTopic(topic(run_tag, t), num_partitions=1, replication_factor=1)
                              for t in config.STREAMED_TABLES])
    for f in fs.values():
        f.result(30)


def delete_topics(run_tag: str) -> None:
    admin = AdminClient({"bootstrap.servers": config.KAFKA_BOOTSTRAP})
    for f in admin.delete_topics([topic(run_tag, t) for t in config.STREAMED_TABLES]).values():
        try:
            f.result(30)
        except Exception:  # noqa: BLE001 - best-effort cleanup
            pass


def marker_row(seq: int) -> dict:
    return {"o_orderkey": config.MARKER_BASE, "o_custkey": seq, "o_orderstatus": "O", "o_totalprice": "1.00",
            "o_orderdate": "1995-01-01", "o_orderpriority": "1-MARKER", "o_clerk": "marker", "o_shippriority": 0,
            "o_comment": f"freshness marker {seq}"}


class Replayer:
    """Sends events at `rate` events/s; every `marker_every_s` an orders marker row is upserted.

    Records (seq, produce_ts_ms) for each marker in `markers`. The Kafka record timestamp is the
    produce time, which drives the watermark that Paimon commits into its snapshots.
    """

    def __init__(self, stream_dir: Path, run_tag: str, rate: float, duration_s: float, marker_every_s: float = 5.0):
        self.stream_dir, self.run_tag, self.rate = stream_dir, run_tag, rate
        self.duration_s, self.marker_every_s = duration_s, marker_every_s
        self.markers: list[tuple[int, int]] = []
        self.sent = 0
        self.started_ms = 0
        self.finished_ms = 0
        self.thread: threading.Thread | None = None
        self.error: Exception | None = None

    def start(self) -> None:
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def join(self) -> None:
        assert self.thread
        self.thread.join()
        if self.error:
            raise self.error

    def _run(self) -> None:
        try:
            self._replay()
        except Exception as exc:  # noqa: BLE001
            self.error = exc

    def _replay(self) -> None:
        p = Producer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "linger.ms": 5, "compression.type": "lz4",
                      "queue.buffering.max.messages": 500_000})
        topics = {t: topic(self.run_tag, t) for t in config.STREAMED_TABLES}
        t0 = time.monotonic()
        self.started_ms = int(time.time() * 1000)
        next_marker, seq, prev = 0.0, 0, None
        with open(self.stream_dir / "events.jsonl") as f:
            for line in f:
                now = time.monotonic() - t0
                if now >= self.duration_s:
                    break
                if now >= next_marker:
                    seq += 1
                    ts = int(time.time() * 1000)
                    row = marker_row(seq)
                    ev = {"op": "c" if prev is None else "u", "before": prev, "after": row}
                    p.produce(topics["orders"], json.dumps(ev, separators=(",", ":")).encode(), timestamp=ts)
                    self.markers.append((seq, ts))
                    prev, next_marker = row, next_marker + self.marker_every_s
                # pace: event i is due at i / rate
                due = self.sent / self.rate
                if due > now:
                    time.sleep(due - now)
                ev = json.loads(line)
                table = ev.pop("table")
                p.produce(topics[table], json.dumps(ev, separators=(",", ":")).encode(), timestamp=int(time.time() * 1000))
                self.sent += 1
                if self.sent % 200 == 0:
                    p.poll(0)
        p.flush(60)
        self.finished_ms = int(time.time() * 1000)


def end_offsets(run_tag: str) -> dict[str, int]:
    c = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "pib-probe", "enable.auto.commit": False})
    out = {}
    for t in config.STREAMED_TABLES:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic(run_tag, t), 0), timeout=10)
        out[t] = hi - lo
    c.close()
    return out
