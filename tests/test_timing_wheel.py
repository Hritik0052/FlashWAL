"""Tests for the timing wheel and batch accumulator."""

import threading
import time

import pytest

from flashwal.timing_wheel import BatchAccumulator, TimingWheel


class TestTimingWheelBasics:
    def test_power_of_2_validation(self):
        with pytest.raises(ValueError, match="power of 2"):
            TimingWheel(num_slots=100)

    def test_schedule_and_advance_fires_callback(self):
        wheel = TimingWheel(num_slots=16, tick_ms=1.0)
        fired = []
        wheel.schedule(delay_ms=3.0, callback=lambda: fired.append("hit"))

        # Advance 3 ticks — callback should fire on tick 3
        for _ in range(3):
            callbacks = wheel.advance()
            for cb in callbacks:
                cb()

        assert fired == ["hit"]

    def test_cancel_prevents_firing(self):
        wheel = TimingWheel(num_slots=16, tick_ms=1.0)
        fired = []
        timer = wheel.schedule(delay_ms=2.0, callback=lambda: fired.append("hit"))
        wheel.cancel(timer)

        for _ in range(5):
            for cb in wheel.advance():
                cb()

        assert fired == []

    def test_multiple_timers_same_slot(self):
        wheel = TimingWheel(num_slots=16, tick_ms=1.0)
        results = []
        wheel.schedule(delay_ms=2.0, callback=lambda: results.append("a"))
        wheel.schedule(delay_ms=2.0, callback=lambda: results.append("b"))

        for _ in range(2):
            for cb in wheel.advance():
                cb()

        assert sorted(results) == ["a", "b"]

    def test_timer_does_not_fire_early(self):
        wheel = TimingWheel(num_slots=16, tick_ms=1.0)
        fired = []
        wheel.schedule(delay_ms=5.0, callback=lambda: fired.append("hit"))

        # Only advance 3 ticks
        for _ in range(3):
            for cb in wheel.advance():
                cb()

        assert fired == []


class TestTimingWheelBackground:
    def test_background_ticker_fires_callback(self):
        wheel = TimingWheel(num_slots=64, tick_ms=1.0)
        event = threading.Event()
        wheel.schedule(delay_ms=10.0, callback=event.set)

        wheel.start()
        try:
            assert event.wait(timeout=2.0), "Timer did not fire within 2 seconds"
        finally:
            wheel.stop()

    def test_stop_is_idempotent(self):
        wheel = TimingWheel(num_slots=16)
        wheel.start()
        wheel.stop()
        wheel.stop()  # should not raise


class TestBatchAccumulator:
    def test_fires_at_max_batch_size(self):
        wheel = TimingWheel(num_slots=64, tick_ms=1.0)
        dispatched = []

        acc = BatchAccumulator(
            topic="test",
            max_batch_size=4,
            max_wait_ms=1000.0,  # very long — should fire by count, not timeout
            wheel=wheel,
            dispatch=lambda topic: dispatched.append(topic),
        )

        for _ in range(4):
            acc.on_event()

        assert dispatched == ["test"]

    def test_fires_on_timeout(self):
        """If fewer than max_batch_size events arrive, the SLA timer fires."""
        wheel = TimingWheel(num_slots=64, tick_ms=1.0)
        dispatched = []

        acc = BatchAccumulator(
            topic="slow",
            max_batch_size=100,
            max_wait_ms=3.0,
            wheel=wheel,
            dispatch=lambda topic: dispatched.append(topic),
        )

        acc.on_event()  # just one event, well under max_batch_size
        assert dispatched == []

        # Manually advance the wheel past the deadline
        for _ in range(5):
            for cb in wheel.advance():
                cb()

        assert dispatched == ["slow"]

    def test_no_dispatch_without_events(self):
        wheel = TimingWheel(num_slots=16, tick_ms=1.0)
        dispatched = []

        BatchAccumulator(
            topic="idle",
            max_batch_size=10,
            max_wait_ms=2.0,
            wheel=wheel,
            dispatch=lambda topic: dispatched.append(topic),
        )

        # Advance without any events
        for _ in range(10):
            for cb in wheel.advance():
                cb()

        assert dispatched == []

    def test_resets_after_dispatch(self):
        """After a batch fires, a new batch can accumulate."""
        wheel = TimingWheel(num_slots=64, tick_ms=1.0)
        dispatched = []

        acc = BatchAccumulator(
            topic="multi",
            max_batch_size=2,
            max_wait_ms=1000.0,
            wheel=wheel,
            dispatch=lambda topic: dispatched.append(topic),
        )

        acc.on_event()
        acc.on_event()  # first batch fires
        acc.on_event()
        acc.on_event()  # second batch fires

        assert dispatched == ["multi", "multi"]
