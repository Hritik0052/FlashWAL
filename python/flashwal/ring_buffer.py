"""Bounded, power-of-2 ring buffer with backpressure.

The buffer uses monotonically increasing head/tail sequence numbers rather than
wrapping indices.  The actual slot is found with `seq & mask` — a single bitwise
AND that replaces an expensive modulo, which is why capacity must be a power of 2.

Backpressure fires at 90 % utilization: the producer gets a BufferFullError
immediately instead of the system silently eating RAM until the OOM killer
terminates the process.
"""

import threading
from typing import Generic, TypeVar

T = TypeVar("T")

BACKPRESSURE_THRESHOLD = 0.9


class BufferFullError(Exception):
    """Raised when the ring buffer's backpressure threshold is reached."""


class RingBuffer(Generic[T]):
    """Thread-safe, bounded circular buffer.

    Args:
        capacity: Must be a power of 2.  Determines the fixed slot count.
    """

    def __init__(self, capacity: int = 16_384):
        if capacity < 1 or (capacity & (capacity - 1)) != 0:
            raise ValueError(f"capacity must be a power of 2, got {capacity}")

        self._capacity = capacity
        self._mask = capacity - 1
        self._slots: list[T | None] = [None] * capacity
        self._head = 0  # next slot to write
        self._tail = 0  # next slot to read
        self._lock = threading.Lock()

    # ── properties ──────────────────────────────────────────────

    @property
    def capacity(self) -> int:
        return self._capacity

    def __len__(self) -> int:
        with self._lock:
            return self._head - self._tail

    @property
    def utilization(self) -> float:
        return len(self) / self._capacity

    # ── producer side ───────────────────────────────────────────

    def push(self, item: T) -> None:
        """Append *item*.  Raises `BufferFullError` at 90 % utilization."""
        with self._lock:
            count = self._head - self._tail
            if count >= int(self._capacity * BACKPRESSURE_THRESHOLD):
                raise BufferFullError(
                    f"ring buffer at {count}/{self._capacity} "
                    f"({count / self._capacity:.0%} utilization)"
                )
            self._slots[self._head & self._mask] = item
            self._head += 1

    # ── consumer side ───────────────────────────────────────────

    def pop(self) -> T | None:
        """Remove and return the oldest item, or ``None`` if empty."""
        with self._lock:
            if self._head == self._tail:
                return None
            item = self._slots[self._tail & self._mask]
            self._slots[self._tail & self._mask] = None  # release reference
            self._tail += 1
            return item

    def drain(self, max_items: int) -> list[T]:
        """Remove and return up to *max_items* oldest items in one lock acquisition."""
        with self._lock:
            available = self._head - self._tail
            n = min(available, max_items)
            items: list[T] = []
            for _ in range(n):
                items.append(self._slots[self._tail & self._mask])  # type: ignore[arg-type]
                self._slots[self._tail & self._mask] = None
                self._tail += 1
            return items
