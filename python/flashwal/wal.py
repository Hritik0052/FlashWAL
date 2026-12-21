"""
Crash-safe, segmented Write-Ahead Log with binary framing and group commit.

Binary frame layout (big-endian):
    [8B timestamp_ns][4B crc32][2B key_len][4B value_len][key][value]

Header struct format: >QIHI  (18 bytes total)
    Q = uint64  timestamp in nanoseconds
    I = uint32  CRC32 checksum over (key + value)
    H = uint16  key length
    I = uint32  value length
"""

import os
import struct
import time
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

HEADER_FORMAT = ">QIHI"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)  # 18 bytes


@dataclass(frozen=True, slots=True)
class WALRecord:
    timestamp_ns: int
    key: bytes
    value: bytes

    @property
    def frame(self) -> bytes:
        checksum = zlib.crc32(self.key + self.value) & 0xFFFFFFFF
        header = struct.pack(
            HEADER_FORMAT,
            self.timestamp_ns,
            checksum,
            len(self.key),
            len(self.value),
        )
        return header + self.key + self.value


class WALWriter:
    """Append-only, crash-safe WAL writer with segment rotation and group commit.

    Usage:
        writer = WALWriter(data_dir="./wal_data", segment_bytes=16*1024*1024)
        writer.append(key=b"user:1", value=b"hello world")
        writer.flush()   # group commit: fsync to disk
        writer.close()
    """

    def __init__(self, data_dir: str, segment_bytes: int = 16 * 1024 * 1024):
        self._data_dir = Path(data_dir)
        self._data_dir.mkdir(parents=True, exist_ok=True)
        self._segment_bytes = segment_bytes
        self._segment_index = self._find_latest_segment_index()
        self._fd: int | None = None
        self._bytes_written = 0
        self._pending_count = 0
        self._open_segment()

    def append(self, key: bytes, value: bytes) -> WALRecord:
        record = WALRecord(
            timestamp_ns=time.time_ns(),
            key=key,
            value=value,
        )
        frame = record.frame
        if self._bytes_written + len(frame) > self._segment_bytes:
            self._rotate_segment()
        os.write(self._fd, frame)
        self._bytes_written += len(frame)
        self._pending_count += 1
        return record

    def flush(self):
        """Group commit: fsync all pending writes to durable storage."""
        if self._fd is not None and self._pending_count > 0:
            os.fsync(self._fd)
            self._pending_count = 0

    def close(self):
        if self._fd is not None:
            self.flush()
            os.close(self._fd)
            self._fd = None

    @property
    def current_segment_path(self) -> Path:
        return self._data_dir / f"wal_{self._segment_index:06d}.log"

    def _open_segment(self):
        path = self.current_segment_path
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        self._fd = os.open(str(path), flags, 0o644)
        self._bytes_written = os.fstat(self._fd).st_size

    def _rotate_segment(self):
        self.flush()
        os.close(self._fd)
        self._segment_index += 1
        self._bytes_written = 0
        self._open_segment()

    def _find_latest_segment_index(self) -> int:
        indices = []
        for entry in self._data_dir.iterdir():
            if entry.name.startswith("wal_") and entry.name.endswith(".log"):
                try:
                    idx = int(entry.stem.split("_")[1])
                    indices.append(idx)
                except (ValueError, IndexError):
                    continue
        return max(indices) if indices else 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class WALReader:
    """Reads and validates WAL segments, recovering from crashes by truncating
    corrupted trailing frames.

    Usage:
        reader = WALReader(data_dir="./wal_data")
        for record in reader.recover():
            process(record)
    """

    def __init__(self, data_dir: str):
        self._data_dir = Path(data_dir)

    def recover(self) -> Iterator[WALRecord]:
        """Scan all segments in order. Validate CRC32 on every record.
        Truncate any incomplete trailing frame (crash artifact)."""
        for segment_path in self._sorted_segments():
            yield from self._read_segment(segment_path)

    def _sorted_segments(self) -> list[Path]:
        segments = []
        if not self._data_dir.exists():
            return segments
        for entry in self._data_dir.iterdir():
            if entry.name.startswith("wal_") and entry.name.endswith(".log"):
                segments.append(entry)
        segments.sort(key=lambda p: p.name)
        return segments

    def _read_segment(self, path: Path) -> Iterator[WALRecord]:
        file_size = path.stat().st_size
        last_valid_offset = 0

        with open(path, "rb") as f:
            while True:
                header_data = f.read(HEADER_SIZE)
                if len(header_data) == 0:
                    break
                if len(header_data) < HEADER_SIZE:
                    break  # incomplete header — crash artifact

                timestamp_ns, stored_crc, key_len, value_len = struct.unpack(
                    HEADER_FORMAT, header_data
                )

                payload_size = key_len + value_len
                payload = f.read(payload_size)
                if len(payload) < payload_size:
                    break  # incomplete payload — crash artifact

                computed_crc = zlib.crc32(payload) & 0xFFFFFFFF
                if computed_crc != stored_crc:
                    break  # corrupted record

                key = payload[:key_len]
                value = payload[key_len:]
                last_valid_offset = f.tell()

                yield WALRecord(timestamp_ns=timestamp_ns, key=key, value=value)

        if last_valid_offset < file_size:
            os.truncate(str(path), last_valid_offset)
