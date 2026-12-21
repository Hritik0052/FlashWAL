"""Tests for the Write-Ahead Log: basic I/O, segment rotation, and crash recovery."""

import os
import struct
import tempfile
import zlib

import pytest

from flashwal.wal import HEADER_FORMAT, HEADER_SIZE, WALReader, WALRecord, WALWriter


@pytest.fixture
def wal_dir(tmp_path):
    return str(tmp_path / "wal_data")


class TestWALRecord:
    def test_frame_round_trip(self):
        """A record's binary frame encodes and can be decoded correctly."""
        rec = WALRecord(timestamp_ns=123456789, key=b"user:1", value=b"hello")
        frame = rec.frame

        ts, crc, klen, vlen = struct.unpack(HEADER_FORMAT, frame[:HEADER_SIZE])
        assert ts == 123456789
        assert klen == 6
        assert vlen == 5
        assert frame[HEADER_SIZE : HEADER_SIZE + klen] == b"user:1"
        assert frame[HEADER_SIZE + klen :] == b"hello"

        payload = frame[HEADER_SIZE:]
        assert zlib.crc32(payload) & 0xFFFFFFFF == crc

    def test_empty_key_and_value(self):
        rec = WALRecord(timestamp_ns=0, key=b"", value=b"")
        frame = rec.frame
        assert len(frame) == HEADER_SIZE


class TestWALWriterReader:
    def test_write_and_read_back(self, wal_dir):
        """Records written by WALWriter are faithfully recovered by WALReader."""
        with WALWriter(wal_dir) as writer:
            writer.append(key=b"k1", value=b"v1")
            writer.append(key=b"k2", value=b"v2")
            writer.append(key=b"k3", value=b"v3")

        records = list(WALReader(wal_dir).recover())
        assert len(records) == 3
        assert records[0].key == b"k1" and records[0].value == b"v1"
        assert records[1].key == b"k2" and records[1].value == b"v2"
        assert records[2].key == b"k3" and records[2].value == b"v3"

    def test_timestamps_are_monotonic(self, wal_dir):
        with WALWriter(wal_dir) as writer:
            r1 = writer.append(key=b"a", value=b"1")
            r2 = writer.append(key=b"b", value=b"2")
        assert r2.timestamp_ns >= r1.timestamp_ns

    def test_large_payload(self, wal_dir):
        big_value = os.urandom(64 * 1024)  # 64 KB
        with WALWriter(wal_dir) as writer:
            writer.append(key=b"big", value=big_value)

        records = list(WALReader(wal_dir).recover())
        assert len(records) == 1
        assert records[0].value == big_value


class TestSegmentRotation:
    def test_rotation_creates_new_segment(self, wal_dir):
        segment_size = 256  # tiny segment to force rotation quickly
        with WALWriter(wal_dir, segment_bytes=segment_size) as writer:
            for i in range(50):
                writer.append(key=f"k{i}".encode(), value=b"x" * 100)

        segments = sorted(os.listdir(wal_dir))
        assert len(segments) > 1, "Expected multiple segments after rotation"

        records = list(WALReader(wal_dir).recover())
        assert len(records) == 50

    def test_resume_after_close_and_reopen(self, wal_dir):
        """Closing and reopening a writer appends to the latest segment."""
        with WALWriter(wal_dir) as writer:
            writer.append(key=b"first", value=b"1")

        with WALWriter(wal_dir) as writer:
            writer.append(key=b"second", value=b"2")

        records = list(WALReader(wal_dir).recover())
        assert len(records) == 2
        assert records[0].key == b"first"
        assert records[1].key == b"second"


class TestCrashRecovery:
    def test_truncated_header_is_repaired(self, wal_dir):
        """Simulate a crash mid-header-write: the incomplete bytes are truncated."""
        with WALWriter(wal_dir) as writer:
            writer.append(key=b"good", value=b"data")
            writer.flush()

        # Append a partial header (simulating a crash mid-write)
        seg_path = os.path.join(wal_dir, "wal_000000.log")
        original_size = os.path.getsize(seg_path)
        with open(seg_path, "ab") as f:
            f.write(b"\x00" * 10)  # 10 bytes of a would-be 18-byte header

        records = list(WALReader(wal_dir).recover())
        assert len(records) == 1
        assert records[0].key == b"good"
        # Reader should have truncated the junk bytes
        assert os.path.getsize(seg_path) == original_size

    def test_corrupted_crc_stops_reading(self, wal_dir):
        """A record with a bad CRC32 is treated as a crash boundary."""
        with WALWriter(wal_dir) as writer:
            writer.append(key=b"ok1", value=b"v1")
            writer.append(key=b"ok2", value=b"v2")
            writer.flush()

        seg_path = os.path.join(wal_dir, "wal_000000.log")
        with open(seg_path, "r+b") as f:
            # Corrupt the CRC of the second record (offset = size of first frame)
            first_frame_size = HEADER_SIZE + 3 + 2  # key=b"ok1", value=b"v1"
            f.seek(first_frame_size + 8)  # skip timestamp, land on CRC
            f.write(b"\xff\xff\xff\xff")  # bad CRC

        records = list(WALReader(wal_dir).recover())
        assert len(records) == 1
        assert records[0].key == b"ok1"

    def test_truncated_payload_is_repaired(self, wal_dir):
        """Simulate crash mid-payload: header is valid but payload is short."""
        with WALWriter(wal_dir) as writer:
            writer.append(key=b"safe", value=b"intact")
            writer.flush()

        seg_path = os.path.join(wal_dir, "wal_000000.log")
        original_size = os.path.getsize(seg_path)

        # Append a valid header claiming 100 bytes of payload, but only write 20
        fake_key = b"k"
        fake_value_len = 99
        fake_crc = zlib.crc32(fake_key + b"\x00" * fake_value_len) & 0xFFFFFFFF
        fake_header = struct.pack(HEADER_FORMAT, 0, fake_crc, len(fake_key), fake_value_len)
        with open(seg_path, "ab") as f:
            f.write(fake_header)
            f.write(fake_key)
            f.write(b"\x00" * 10)  # only 11 bytes of claimed 100

        records = list(WALReader(wal_dir).recover())
        assert len(records) == 1
        assert records[0].key == b"safe"
        assert os.path.getsize(seg_path) == original_size

    def test_empty_wal_dir_recovers_nothing(self, wal_dir):
        os.makedirs(wal_dir, exist_ok=True)
        records = list(WALReader(wal_dir).recover())
        assert records == []

    def test_nonexistent_dir_recovers_nothing(self, tmp_path):
        records = list(WALReader(str(tmp_path / "does_not_exist")).recover())
        assert records == []
