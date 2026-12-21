"""Core StreamEngine: wires WAL, Ring Buffer, and Timing Wheel together."""

import threading
from typing import Callable

from flashwal.config import EngineConfig
from flashwal.ring_buffer import BufferFullError, RingBuffer
from flashwal.timing_wheel import BatchAccumulator, TimingWheel
from flashwal.wal import WALReader, WALRecord, WALWriter


class StreamEngine:
    """Embedded event streaming engine with crash-safe persistence,
    bounded buffering, and time-sensitive micro-batching.

    Usage:
        engine = StreamEngine(data_dir="./wal_data")

        @engine.batch_consumer(topic="llm_batch", max_batch_size=32, max_wait_ms=10)
        def process(records):
            ...

        engine.start()
        engine.publish(topic="llm_batch", key=b"u1", payload=b"hello")
    """

    def __init__(
        self,
        data_dir: str,
        config: EngineConfig | None = None,
    ):
        self._config = config or EngineConfig()
        self._data_dir = data_dir
        self._wal = WALWriter(data_dir, segment_bytes=self._config.wal_segment_bytes)
        self._buffer: RingBuffer[WALRecord] = RingBuffer(self._config.ring_buffer_capacity)
        self._wheel = TimingWheel()
        self._consumers: dict[str, Callable] = {}
        self._accumulators: dict[str, BatchAccumulator] = {}
        self._started = False
        self._flush_lock = threading.Lock()
        self._pending_since_flush = 0

    # ── producer API ────────────────────────────────────────────

    def publish(self, topic: str, key: bytes, payload: bytes) -> WALRecord:
        """Publish an event. Raises ``BufferFullError`` if backpressure is active."""
        record = self._wal.append(key=key, value=payload)

        self._buffer.push(record)

        with self._flush_lock:
            self._pending_since_flush += 1
            if self._pending_since_flush >= self._config.group_commit_records:
                self._wal.flush()
                self._pending_since_flush = 0

        if topic in self._accumulators:
            self._accumulators[topic].on_event()

        return record

    # ── consumer API ────────────────────────────────────────────

    def batch_consumer(
        self,
        topic: str,
        max_batch_size: int = 32,
        max_wait_ms: float = 10.0,
    ) -> Callable:
        """Decorator that registers a batch consumer for *topic*."""

        def decorator(fn: Callable) -> Callable:
            self._consumers[topic] = fn
            self._accumulators[topic] = BatchAccumulator(
                topic=topic,
                max_batch_size=max_batch_size,
                max_wait_ms=max_wait_ms,
                wheel=self._wheel,
                dispatch=self._dispatch_batch,
            )
            return fn

        return decorator

    def _dispatch_batch(self, topic: str) -> None:
        consumer = self._consumers.get(topic)
        if consumer is None:
            return

        acc = self._accumulators[topic]
        records = self._buffer.drain(acc.max_batch_size)
        if records:
            self._wal.flush()
            consumer(records)

    # ── lifecycle ───────────────────────────────────────────────

    def start(self) -> None:
        """Start the timing wheel background ticker."""
        if self._started:
            return
        self._wheel.start()
        self._started = True

    def stop(self) -> None:
        """Stop the engine and flush remaining data to disk."""
        self._wheel.stop()
        self._wal.flush()
        self._started = False

    def close(self) -> None:
        """Stop and release all resources."""
        self.stop()
        self._wal.close()

    def recover(self):
        """Replay WAL segments and return all durable records."""
        return list(WALReader(self._data_dir).recover())

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, *exc):
        self.close()
