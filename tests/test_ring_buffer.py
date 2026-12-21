"""Tests for the bounded ring buffer with backpressure."""

import threading

import pytest

from flashwal.ring_buffer import BACKPRESSURE_THRESHOLD, BufferFullError, RingBuffer


class TestRingBufferBasics:
    def test_push_and_pop(self):
        buf = RingBuffer(capacity=4)
        buf.push("a")
        buf.push("b")
        assert buf.pop() == "a"
        assert buf.pop() == "b"
        assert buf.pop() is None

    def test_len_tracks_active_items(self):
        buf = RingBuffer(capacity=8)
        assert len(buf) == 0
        buf.push(1)
        buf.push(2)
        assert len(buf) == 2
        buf.pop()
        assert len(buf) == 1

    def test_fifo_ordering(self):
        buf = RingBuffer(capacity=8)
        for i in range(5):
            buf.push(i)
        result = [buf.pop() for _ in range(5)]
        assert result == [0, 1, 2, 3, 4]

    def test_wrap_around(self):
        """Items survive the index wrapping past the end of the array."""
        buf = RingBuffer(capacity=4)
        # Fill and drain twice to force wrap-around
        for cycle in range(3):
            buf.push(f"cycle{cycle}-a")
            buf.push(f"cycle{cycle}-b")
            assert buf.pop() == f"cycle{cycle}-a"
            assert buf.pop() == f"cycle{cycle}-b"


class TestCapacityValidation:
    def test_non_power_of_2_rejected(self):
        with pytest.raises(ValueError, match="power of 2"):
            RingBuffer(capacity=3)

    def test_zero_rejected(self):
        with pytest.raises(ValueError, match="power of 2"):
            RingBuffer(capacity=0)

    def test_valid_powers_of_2(self):
        for cap in [1, 2, 4, 8, 1024, 65536]:
            buf = RingBuffer(capacity=cap)
            assert buf.capacity == cap


class TestBackpressure:
    def test_raises_at_90_percent(self):
        """Backpressure fires at 90% utilization, not at 100%."""
        buf = RingBuffer(capacity=16)
        threshold = int(16 * BACKPRESSURE_THRESHOLD)  # 14

        # Fill up to threshold
        for i in range(threshold):
            buf.push(i)

        # Next push should fail
        with pytest.raises(BufferFullError):
            buf.push("overflow")

    def test_draining_clears_backpressure(self):
        buf = RingBuffer(capacity=16)
        threshold = int(16 * BACKPRESSURE_THRESHOLD)

        for i in range(threshold):
            buf.push(i)

        # Drain some items
        buf.pop()
        buf.pop()

        # Now push should succeed again
        buf.push("ok")

    def test_utilization_property(self):
        buf = RingBuffer(capacity=8)
        assert buf.utilization == 0.0
        buf.push(1)
        assert buf.utilization == 0.125  # 1/8


class TestDrain:
    def test_drain_returns_batch(self):
        buf = RingBuffer(capacity=16)
        for i in range(10):
            buf.push(i)

        batch = buf.drain(5)
        assert batch == [0, 1, 2, 3, 4]
        assert len(buf) == 5

    def test_drain_fewer_than_requested(self):
        buf = RingBuffer(capacity=8)
        buf.push("a")
        buf.push("b")
        batch = buf.drain(10)
        assert batch == ["a", "b"]
        assert len(buf) == 0

    def test_drain_empty_buffer(self):
        buf = RingBuffer(capacity=4)
        assert buf.drain(5) == []


class TestThreadSafety:
    def test_concurrent_push_pop(self):
        """Multiple threads pushing and popping should not lose or duplicate items."""
        buf = RingBuffer(capacity=1024)
        errors = []
        produced = []
        consumed = []

        def producer(start, count):
            for i in range(count):
                try:
                    buf.push(start + i)
                    produced.append(start + i)
                except BufferFullError:
                    pass

        def consumer(count):
            for _ in range(count):
                item = buf.pop()
                if item is not None:
                    consumed.append(item)

        threads = [
            threading.Thread(target=producer, args=(0, 200)),
            threading.Thread(target=producer, args=(1000, 200)),
            threading.Thread(target=consumer, args=(400,)),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        # Drain remaining
        while True:
            item = buf.pop()
            if item is None:
                break
            consumed.append(item)

        # Every consumed item was produced, no duplicates
        assert len(consumed) == len(set(consumed))
        for item in consumed:
            assert item in produced
