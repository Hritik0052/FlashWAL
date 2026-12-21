"""O(1) Hierarchical Timing Wheel for micro-batch SLA scheduling.

The wheel has a fixed number of slots (default 1024, power of 2).  Each slot
represents one millisecond.  A rotating cursor ticks forward every ~1 ms and
fires every callback found in the current slot.

Inserting a timer is O(1): compute ``(current_tick + delay_ms) & mask`` and
append the callback to that slot's list.  Advancing the cursor is O(1) plus
the cost of firing callbacks in the slot (which is the useful work).

For micro-batching, each topic gets one pending timer.  When the first event
arrives on an idle topic, a timer is scheduled at ``now + max_wait_ms``.  If
``max_batch_size`` events arrive before the timer fires, the batch is
dispatched early and the timer is cancelled.  Either way, dispatch happens
within the SLA window.
"""

import threading
import time
from dataclasses import dataclass, field
from typing import Callable


@dataclass
class _Timer:
    deadline_tick: int
    callback: Callable[[], None]
    cancelled: bool = False


class TimingWheel:
    """Single-level timing wheel with millisecond resolution.

    Args:
        num_slots: Number of wheel slots (must be power of 2).
        tick_ms: Nominal tick interval in milliseconds.
    """

    def __init__(self, num_slots: int = 1024, tick_ms: float = 1.0):
        if num_slots < 1 or (num_slots & (num_slots - 1)) != 0:
            raise ValueError(f"num_slots must be a power of 2, got {num_slots}")

        self._num_slots = num_slots
        self._mask = num_slots - 1
        self._tick_ms = tick_ms
        self._slots: list[list[_Timer]] = [[] for _ in range(num_slots)]
        self._current_tick = 0
        self._lock = threading.Lock()
        self._running = False
        self._thread: threading.Thread | None = None

    @property
    def current_tick(self) -> int:
        return self._current_tick

    # ── timer management ────────────────────────────────────────

    def schedule(self, delay_ms: float, callback: Callable[[], None]) -> _Timer:
        """Schedule *callback* to fire after *delay_ms* milliseconds.  O(1)."""
        delay_ticks = max(1, int(delay_ms / self._tick_ms))
        with self._lock:
            deadline = self._current_tick + delay_ticks
            timer = _Timer(deadline_tick=deadline, callback=callback)
            slot_index = deadline & self._mask
            self._slots[slot_index].append(timer)
        return timer

    def cancel(self, timer: _Timer) -> None:
        """Cancel a pending timer so its callback won't fire."""
        timer.cancelled = True

    # ── wheel advancement ───────────────────────────────────────

    def advance(self) -> list[Callable[[], None]]:
        """Advance the wheel by one tick and return callbacks to fire.

        Separating "collect" from "fire" lets callers run callbacks outside the
        lock, which keeps the critical section short.
        """
        with self._lock:
            self._current_tick += 1
            slot_index = self._current_tick & self._mask
            timers = self._slots[slot_index]
            self._slots[slot_index] = []

        fired: list[Callable[[], None]] = []
        for t in timers:
            if not t.cancelled and t.deadline_tick <= self._current_tick:
                fired.append(t.callback)
            elif not t.cancelled:
                with self._lock:
                    new_slot = t.deadline_tick & self._mask
                    self._slots[new_slot].append(t)
        return fired

    # ── background ticker ───────────────────────────────────────

    def start(self) -> None:
        """Start a background thread that ticks the wheel every ``tick_ms``."""
        if self._running:
            return
        self._running = True
        self._thread = threading.Thread(target=self._tick_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop the background ticker."""
        self._running = False
        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def _tick_loop(self) -> None:
        interval = self._tick_ms / 1000.0
        while self._running:
            callbacks = self.advance()
            for cb in callbacks:
                try:
                    cb()
                except Exception:
                    pass
            time.sleep(interval)


@dataclass
class BatchAccumulator:
    """Tracks pending events for one topic and decides when to dispatch.

    Ties together the ring buffer (item count) and timing wheel (SLA deadline).
    When either ``max_batch_size`` items arrive or ``max_wait_ms`` elapses,
    the ``dispatch`` callback fires with the current batch.
    """

    topic: str
    max_batch_size: int
    max_wait_ms: float
    wheel: TimingWheel
    dispatch: Callable[[str], None]  # called with topic name when batch is ready
    _count: int = field(default=0, init=False)
    _timer: _Timer | None = field(default=None, init=False)
    _lock: threading.Lock = field(default_factory=threading.Lock, init=False)

    def on_event(self) -> None:
        """Called each time an event is published to this topic."""
        with self._lock:
            self._count += 1

            if self._count == 1:
                self._timer = self.wheel.schedule(
                    self.max_wait_ms,
                    self._on_timeout,
                )

            if self._count >= self.max_batch_size:
                self._fire()

    def _on_timeout(self) -> None:
        with self._lock:
            if self._count > 0:
                self._fire()

    def _fire(self) -> None:
        """Must be called while holding self._lock."""
        if self._timer is not None:
            self.wheel.cancel(self._timer)
            self._timer = None
        count = self._count
        self._count = 0
        if count > 0:
            self.dispatch(self.topic)
