"""Integration tests for the StreamEngine."""

import threading
import time

import pytest

from flashwal import BufferFullError, StreamEngine, EngineConfig


@pytest.fixture
def engine_dir(tmp_path):
    return str(tmp_path / "engine_data")


class TestStreamEngine:
    def test_publish_and_recover(self, engine_dir):
        """Published events survive engine close and can be recovered from WAL."""
        config = EngineConfig(ring_buffer_capacity=64)
        engine = StreamEngine(data_dir=engine_dir, config=config)

        engine.publish(topic="t1", key=b"k1", payload=b"hello")
        engine.publish(topic="t1", key=b"k2", payload=b"world")
        engine.close()

        records = StreamEngine(data_dir=engine_dir, config=config).recover()
        assert len(records) == 2
        assert records[0].key == b"k1"
        assert records[1].value == b"world"

    def test_batch_consumer_fires_at_batch_size(self, engine_dir):
        """Consumer receives a batch when max_batch_size events are published."""
        config = EngineConfig(ring_buffer_capacity=64)
        batches = []

        with StreamEngine(data_dir=engine_dir, config=config) as engine:
            @engine.batch_consumer(topic="batch_test", max_batch_size=3, max_wait_ms=5000)
            def handler(records):
                batches.append(records)

            engine.publish(topic="batch_test", key=b"a", payload=b"1")
            engine.publish(topic="batch_test", key=b"b", payload=b"2")
            engine.publish(topic="batch_test", key=b"c", payload=b"3")  # triggers batch

        assert len(batches) == 1
        assert len(batches[0]) == 3

    def test_batch_consumer_fires_on_timeout(self, engine_dir):
        """Consumer fires when max_wait_ms elapses, even with fewer events."""
        config = EngineConfig(ring_buffer_capacity=64)
        event = threading.Event()
        batches = []

        with StreamEngine(data_dir=engine_dir, config=config) as engine:
            @engine.batch_consumer(topic="timeout_test", max_batch_size=100, max_wait_ms=20)
            def handler(records):
                batches.append(records)
                event.set()

            engine.publish(topic="timeout_test", key=b"only", payload=b"one")
            event.wait(timeout=2.0)

        assert len(batches) == 1
        assert len(batches[0]) >= 1

    def test_backpressure_raises_buffer_full(self, engine_dir):
        """Publishing beyond buffer capacity raises BufferFullError."""
        config = EngineConfig(ring_buffer_capacity=16)  # small buffer
        engine = StreamEngine(data_dir=engine_dir, config=config)

        with pytest.raises(BufferFullError):
            for i in range(100):
                engine.publish(topic="flood", key=f"k{i}".encode(), payload=b"x" * 64)

        engine.close()

    def test_context_manager(self, engine_dir):
        """Engine works as a context manager (start on enter, close on exit)."""
        config = EngineConfig(ring_buffer_capacity=32)
        with StreamEngine(data_dir=engine_dir, config=config) as engine:
            rec = engine.publish(topic="ctx", key=b"k", payload=b"v")
            assert rec.key == b"k"

    def test_multiple_topics(self, engine_dir):
        """Different topics dispatch to different consumers independently."""
        config = EngineConfig(ring_buffer_capacity=128)
        topic_a_batches = []
        topic_b_batches = []

        with StreamEngine(data_dir=engine_dir, config=config) as engine:
            @engine.batch_consumer(topic="alpha", max_batch_size=2, max_wait_ms=5000)
            def handle_a(records):
                topic_a_batches.append(len(records))

            @engine.batch_consumer(topic="beta", max_batch_size=3, max_wait_ms=5000)
            def handle_b(records):
                topic_b_batches.append(len(records))

            # Fire topic alpha (batch_size=2)
            engine.publish(topic="alpha", key=b"a1", payload=b"1")
            engine.publish(topic="alpha", key=b"a2", payload=b"2")

            # Fire topic beta (batch_size=3)
            engine.publish(topic="beta", key=b"b1", payload=b"1")
            engine.publish(topic="beta", key=b"b2", payload=b"2")
            engine.publish(topic="beta", key=b"b3", payload=b"3")

        assert topic_a_batches == [2]
        assert topic_b_batches == [3]
