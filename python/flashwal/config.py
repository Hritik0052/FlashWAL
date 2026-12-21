"""Hardware-aware engine configuration."""

import os
import struct
from dataclasses import dataclass


@dataclass
class EngineConfig:
    wal_segment_bytes: int = 16 * 1024 * 1024  # 16 MB default
    group_commit_records: int = 500
    group_commit_interval_ms: float = 5.0
    ring_buffer_capacity: int = 16_384  # 2^14
    max_memory_mb: int = 256

    @classmethod
    def auto_detect(cls) -> "EngineConfig":
        total_ram_mb = _detect_total_ram_mb()
        if total_ram_mb >= 8_000:
            return cls(
                wal_segment_bytes=256 * 1024 * 1024,
                group_commit_records=5_000,
                ring_buffer_capacity=1_048_576,  # 2^20
                max_memory_mb=int(total_ram_mb * 0.65),
            )
        return cls()


def _detect_total_ram_mb() -> int:
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) // 1024
    except FileNotFoundError:
        pass
    return 1024
