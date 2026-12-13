"""Replay a recorded change stream into Kafka at a controlled rate, with freshness markers."""

from __future__ import annotations

import hashlib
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
    fs = admin.create_topics(
        [NewTopic(topic(run_tag, t), num_partitions=1, replication_factor=1) for t in config.STREAMED_TABLES]
    )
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
    return {
        "o_orderkey": config.MARKER_BASE,
        "o_custkey": seq,
        "o_orderstatus": "O",
        "o_totalprice": "1.00",
        "o_orderdate": "1995-01-01",
        "o_orderpriority": "1-MARKER",
        "o_clerk": "marker",
        "o_shippriority": 0,
        "o_comment": f"freshness marker {seq}",
    }


class Replayer:
    """Sends the first `n_events` of a recorded stream at `rate` events/s (None = as fast as possible).

    With a rate, an orders marker row is upserted every `marker_every_s` seconds (every
    marker_every_s * rate events). The number of records per topic is fully determined up front
    (`plan`), so the Flink job can be bounded at exactly those offsets and finish by itself after a
    final checkpoint. The Kafka record timestamp is the produce time; it drives the watermark that
    Paimon commits into its snapshots.
    """

    def __init__(
        self,
        stream_dir: Path,
        run_tag: str,
        rate: float | None,
        n_events: int,
        marker_every_s: float | None = None,
    ):
        self.stream_dir, self.run_tag, self.rate, self.n_events = stream_dir, run_tag, rate, n_events
        self.marker_every = max(1, int(marker_every_s * rate)) if rate and marker_every_s else None
        self.markers: list[tuple[int, int]] = []
        self.sent = 0
        self.started_ms = 0
        self.finished_ms = 0
        self.thread: threading.Thread | None = None
        self.digests: dict = {}
        self.error: Exception | None = None
        self.abort = threading.Event()
        self.delivery_errors = 0
        self.client_errors: list[str] = []

    def plan(self) -> dict[str, int]:
        """Records per topic this replay will produce."""
        counts = {t: 0 for t in config.STREAMED_TABLES}
        with open(self.stream_dir / "events.jsonl") as f:
            for i, line in enumerate(f):
                if i >= self.n_events:
                    break
                counts[json.loads(line)["table"]] += 1
        if self.marker_every:
            # one marker every marker_every events, plus a final one after the last event
            counts["orders"] += -(-self.n_events // self.marker_every) + 1
        return counts

    def start(self) -> None:
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def join(self, timeout: float | None = None, check=None) -> None:
        """Wait for the replay; `check()` is called every second and may raise (the replay is then aborted)."""
        assert self.thread
        deadline = time.time() + timeout if timeout else None
        while self.thread.is_alive():
            if check:
                try:
                    check()
                except Exception:
                    self.abort.set()
                    raise
            if deadline and time.time() > deadline:
                self.abort.set()
                raise TimeoutError(f"replay did not finish within {timeout:.0f}s")
            self.thread.join(1.0)
        if self.error:
            raise self.error

    def _run(self) -> None:
        try:
            self._replay()
        except Exception as exc:  # noqa: BLE001
            self.error = exc

    def _replay(self) -> None:
        p = Producer(
            {
                "bootstrap.servers": config.KAFKA_BOOTSTRAP,
                "linger.ms": 5,
                # keeps per-partition order and avoids duplicates when a batch is retried (a host that pages can
                # make produce requests time out); without it a retried batch can land after a later one
                "enable.idempotence": True,
                "compression.type": "lz4",
                "queue.buffering.max.messages": 1_000_000,
                "error_cb": self._on_client_error,
                "on_delivery": self._on_delivery,
            }
        )
        topics = {t: topic(self.run_tag, t) for t in config.STREAMED_TABLES}
        self.digests = {t: hashlib.sha256() for t in topics.values()}
        produce = p.produce

        def send(tp: str, value: bytes, timestamp: int) -> None:
            if self.abort.is_set():
                raise RuntimeError("replay aborted")
            if self.delivery_errors or any("ALL_BROKERS_DOWN" in e for e in self.client_errors):
                raise RuntimeError(
                    f"producer cannot deliver: {self.delivery_errors} failed deliveries, {self.client_errors[:3]}"
                )
            self.digests[tp].update(hashlib.sha256(value).digest())
            produce(tp, value, timestamp=timestamp)

        t0 = time.monotonic()
        self.started_ms = int(time.time() * 1000)
        seq, prev = 0, None
        with open(self.stream_dir / "events.jsonl") as f:
            for i, line in enumerate(f):
                if i >= self.n_events:
                    break
                if self.rate:
                    due = i / self.rate
                    now = time.monotonic() - t0
                    if due > now:
                        time.sleep(due - now)
                    if self.marker_every and i % self.marker_every == 0:
                        seq += 1
                        ts = int(time.time() * 1000)
                        row = marker_row(seq)
                        ev = {"op": "c" if prev is None else "u", "before": prev, "after": row}
                        send(topics["orders"], json.dumps(ev, separators=(",", ":")).encode(), timestamp=ts)
                        self.markers.append((seq, ts))
                        prev = row
                ev = json.loads(line)
                table = ev.pop("table")
                send(
                    topics[table],
                    json.dumps(ev, separators=(",", ":")).encode(),
                    timestamp=int(time.time() * 1000),
                )
                self.sent += 1
                if self.sent % 500 == 0:
                    p.poll(0)
        if self.marker_every:
            # final marker: once a reader sees it, the reader sees every event of the replay
            seq += 1
            ts = int(time.time() * 1000)
            row = marker_row(seq)
            ev = {"op": "c" if prev is None else "u", "before": prev, "after": row}
            send(topics["orders"], json.dumps(ev, separators=(",", ":")).encode(), timestamp=ts)
            self.markers.append((seq, ts))
        left = p.flush(120)
        if left or self.delivery_errors:
            raise RuntimeError(
                f"producer: {left} messages undelivered, {self.delivery_errors} failed deliveries"
            )
        self.finished_ms = int(time.time() * 1000)

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.delivery_errors += 1

    def _on_client_error(self, err) -> None:
        self.client_errors.append(str(err))


def end_offsets(run_tag: str) -> dict[str, int]:
    c = Consumer(
        {"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": "pib-probe", "enable.auto.commit": False}
    )
    out = {}
    for t in config.STREAMED_TABLES:
        lo, hi = c.get_watermark_offsets(TopicPartition(topic(run_tag, t), 0), timeout=10)
        out[t] = hi - lo
    c.close()
    return out


def topic_digests(run_tag: str, expected: dict[str, int], timeout_s: float = 120) -> dict[str, str]:
    """Read each topic of a replay from the start and hash its values in offset order (same scheme as Replayer)."""
    out = {}
    for t in config.STREAMED_TABLES:
        tp = topic(run_tag, t)
        c = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": f"pib-check-{run_tag}",
                      "enable.auto.commit": False, "auto.offset.reset": "earliest"})  # fmt: skip
        c.assign([TopicPartition(tp, 0, 0)])
        h, n, deadline = hashlib.sha256(), 0, time.time() + timeout_s
        while n < expected[t] and time.time() < deadline:
            for m in c.consume(10_000, 1.0):
                if m.error():
                    continue
                h.update(hashlib.sha256(m.value()).digest())
                n += 1
        c.close()
        out[tp] = h.hexdigest() if n == expected[t] else f"incomplete:{n}"
    return out
