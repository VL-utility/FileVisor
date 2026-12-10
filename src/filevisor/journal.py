"""Append-only, receipt-chained event journal for resumable FileVisor sessions.

Journal replay is deliberately observational: this module verifies and yields
records but never executes operations described by those records.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import struct
from typing import Any, Callable, Mapping


MAGIC = b"FVJR"
VERSION = 1
HEADER = struct.Struct("<4sII")
RECORD = struct.Struct("<QQI32s")
INDEX_ENTRY = struct.Struct("<QQQ")
ZERO_RECEIPT = b"\x00" * 32
MAX_FRAME_BYTES = 1_048_576


class JournalError(ValueError):
    """Journal encoding, integrity, or checkpoint failure."""


def _canonical(value: Any) -> bytes:
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise JournalError("event payload is not canonical JSON") from exc


def _receipt(previous: bytes, sequence: int, logical_time: int, payload: bytes) -> bytes:
    material = previous + struct.pack("<QQI", sequence, logical_time, len(payload)) + payload
    return hashlib.sha256(material).digest()


@dataclass(frozen=True)
class JournalFrame:
    sequence: int
    logical_time: int
    payload: dict[str, Any]
    receipt: bytes


@dataclass(frozen=True)
class JournalCheckpoint:
    data_offset: int
    index_offset: int
    sequence: int
    last_time: int
    previous_receipt: bytes
    digest: str

    @staticmethod
    def _body(data_offset: int, index_offset: int, sequence: int,
              last_time: int, previous_receipt: bytes) -> dict[str, Any]:
        return {
            "schema": "filevisor.journal-checkpoint.v1",
            "data_offset": data_offset,
            "index_offset": index_offset,
            "sequence": sequence,
            "last_time": last_time,
            "previous_receipt": previous_receipt.hex(),
        }

    @classmethod
    def create(cls, data_offset: int, index_offset: int, sequence: int,
               last_time: int, previous_receipt: bytes) -> "JournalCheckpoint":
        body = cls._body(data_offset, index_offset, sequence, last_time, previous_receipt)
        digest = hashlib.sha256(_canonical(body)).hexdigest()
        return cls(data_offset, index_offset, sequence, last_time, previous_receipt, digest)

    def to_dict(self) -> dict[str, Any]:
        return {
            **self._body(self.data_offset, self.index_offset, self.sequence,
                         self.last_time, self.previous_receipt),
            "digest": self.digest,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, Any]) -> "JournalCheckpoint":
        expected = {
            "schema", "data_offset", "index_offset", "sequence",
            "last_time", "previous_receipt", "digest",
        }
        if not isinstance(value, Mapping) or set(value) != expected:
            raise JournalError("checkpoint schema mismatch")
        if value["schema"] != "filevisor.journal-checkpoint.v1":
            raise JournalError("unsupported checkpoint schema")
        ints = (value["data_offset"], value["index_offset"], value["sequence"], value["last_time"])
        if any(type(item) is not int or item < 0 for item in ints):
            raise JournalError("invalid checkpoint coordinates")
        if not isinstance(value["previous_receipt"], str) or len(value["previous_receipt"]) != 64:
            raise JournalError("invalid checkpoint receipt")
        try:
            previous = bytes.fromhex(value["previous_receipt"])
        except ValueError as exc:
            raise JournalError("invalid checkpoint receipt") from exc
        if len(previous) != 32:
            raise JournalError("invalid checkpoint receipt")
        result = cls.create(*ints, previous)
        if result.digest != value["digest"]:
            raise JournalError("checkpoint digest mismatch")
        return result


class JournalWriter:
    """Append and fsync canonical event frames with a sparse logical-time index."""

    def __init__(self, data_path: str | Path, index_path: str | Path,
                 *, stride: int = 64, max_frame_bytes: int = MAX_FRAME_BYTES) -> None:
        if type(stride) is not int or stride < 1:
            raise ValueError("stride must be a positive integer")
        if type(max_frame_bytes) is not int or not 1 <= max_frame_bytes <= MAX_FRAME_BYTES:
            raise ValueError("max_frame_bytes must be within the hard frame limit")
        self.data_path = Path(data_path)
        self.index_path = Path(index_path)
        self.stride = stride
        self.max_frame_bytes = max_frame_bytes
        self.data_path.parent.mkdir(parents=True, exist_ok=True)
        self.index_path.parent.mkdir(parents=True, exist_ok=True)
        self._data = self.data_path.open("xb")
        try:
            self._index = self.index_path.open("xb")
        except Exception:
            self._data.close()
            self.data_path.unlink(missing_ok=True)
            raise
        header = HEADER.pack(MAGIC, VERSION, stride)
        self._data.write(header)
        self._index.write(header)
        self._sequence = 0
        self._last_time = 0
        self._previous_receipt = ZERO_RECEIPT
        self._closed = False
        self._sync()

    @classmethod
    def resume(cls, data_path: str | Path, index_path: str | Path,
               checkpoint: JournalCheckpoint | Mapping[str, Any], *,
               max_frame_bytes: int = MAX_FRAME_BYTES) -> "JournalWriter":
        """Verify the checkpointed prefix, then truncate only the uncommitted suffix."""
        cp = JournalCheckpoint.from_dict(
            checkpoint.to_dict() if isinstance(checkpoint, JournalCheckpoint) else checkpoint
        )
        data = Path(data_path)
        index = Path(index_path)
        with JournalReader(data, index, max_frame_bytes=max_frame_bytes) as reader:
            if cp.data_offset < HEADER.size or cp.index_offset < HEADER.size:
                raise JournalError("checkpoint precedes journal header")
            if cp.data_offset > data.stat().st_size or cp.index_offset > index.stat().st_size:
                raise JournalError("checkpoint extends beyond journal")
            # Verify only the committed prefix. A torn/uncommitted suffix after
            # this boundary is deliberately discarded during recovery.
            reader._data.seek(HEADER.size)
            expected_data = HEADER.size
            expected_index = HEADER.size
            previous = ZERO_RECEIPT
            last_time = 0
            for sequence in range(cp.sequence):
                raw = reader._data.read(RECORD.size)
                if len(raw) != RECORD.size:
                    raise JournalError("checkpoint sequence exceeds verified journal")
                actual_sequence, logical_time, length, receipt = RECORD.unpack(raw)
                if actual_sequence != sequence or length > max_frame_bytes or logical_time < last_time:
                    raise JournalError("checkpointed journal frame is invalid")
                encoded = reader._data.read(length)
                if len(encoded) != length:
                    raise JournalError("truncated checkpointed journal payload")
                try:
                    payload = json.loads(encoded.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise JournalError("invalid checkpointed payload") from exc
                if not isinstance(payload, dict) or _canonical(payload) != encoded:
                    raise JournalError("checkpointed payload is not canonical")
                if receipt != _receipt(previous, sequence, logical_time, encoded):
                    raise JournalError("checkpointed receipt chain mismatch")
                if sequence % reader.stride == 0:
                    expected_index += INDEX_ENTRY.size
                    index_entry = reader._index.read(INDEX_ENTRY.size)
                    expected = INDEX_ENTRY.pack(sequence, logical_time, expected_data)
                    if index_entry != expected:
                        raise JournalError("checkpointed sparse index mismatch")
                expected_data += RECORD.size + length
                previous = receipt
                last_time = logical_time
            if (cp.data_offset != expected_data or cp.index_offset != expected_index
                    or cp.previous_receipt != previous or cp.last_time != last_time):
                raise JournalError("checkpoint does not identify the verified prefix")
            stride = reader.stride
        writer = cls.__new__(cls)
        writer.data_path = data
        writer.index_path = index
        writer.stride = stride
        writer.max_frame_bytes = max_frame_bytes
        writer._data = data.open("r+b")
        try:
            writer._index = index.open("r+b")
        except Exception:
            writer._data.close()
            raise
        writer._data.truncate(cp.data_offset)
        writer._index.truncate(cp.index_offset)
        writer._data.seek(cp.data_offset)
        writer._index.seek(cp.index_offset)
        writer._sequence = cp.sequence
        writer._last_time = cp.last_time
        writer._previous_receipt = cp.previous_receipt
        writer._closed = False
        writer._sync()
        return writer

    def append(self, logical_time: int, payload: Mapping[str, Any]) -> JournalFrame:
        if self._closed:
            raise JournalError("journal writer is closed")
        if type(logical_time) is not int or logical_time < 0:
            raise ValueError("logical_time must be a non-negative integer")
        if not isinstance(payload, Mapping) or not payload:
            raise ValueError("payload must be a non-empty mapping")
        detached = json.loads(_canonical(dict(payload)).decode("utf-8"))
        encoded = _canonical(detached)
        if len(encoded) > self.max_frame_bytes:
            raise JournalError("event exceeds maximum frame size")
        timestamp = max(self._last_time, logical_time)
        receipt = _receipt(self._previous_receipt, self._sequence, timestamp, encoded)
        offset = self._data.tell()
        if self._sequence % self.stride == 0:
            self._index.write(INDEX_ENTRY.pack(self._sequence, timestamp, offset))
        self._data.write(RECORD.pack(self._sequence, timestamp, len(encoded), receipt))
        self._data.write(encoded)
        self._sequence += 1
        self._last_time = timestamp
        self._previous_receipt = receipt
        self._sync()
        return JournalFrame(self._sequence - 1, timestamp, detached, receipt)

    def checkpoint(self) -> JournalCheckpoint:
        if self._closed:
            raise JournalError("journal writer is closed")
        self._sync()
        return JournalCheckpoint.create(
            self._data.tell(), self._index.tell(), self._sequence,
            self._last_time, self._previous_receipt,
        )

    def _sync(self) -> None:
        self._data.flush()
        self._index.flush()
        os.fsync(self._data.fileno())
        os.fsync(self._index.fileno())

    def close(self) -> None:
        if self._closed:
            return
        self._sync()
        self._data.close()
        self._index.close()
        self._closed = True

    def __enter__(self) -> "JournalWriter":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


class JournalReader:
    """Verify, seek, and replay journal records without executing their meaning."""

    def __init__(self, data_path: str | Path, index_path: str | Path,
                 *, max_frame_bytes: int = MAX_FRAME_BYTES) -> None:
        self.data_path = Path(data_path)
        self.index_path = Path(index_path)
        self.max_frame_bytes = max_frame_bytes
        self._data = self.data_path.open("rb")
        self._index = self.index_path.open("rb")
        data_header = self._data.read(HEADER.size)
        index_header = self._index.read(HEADER.size)
        if data_header != index_header or len(data_header) != HEADER.size:
            self.close()
            raise JournalError("journal data/index headers disagree")
        magic, version, stride = HEADER.unpack(data_header)
        if magic != MAGIC or version != VERSION or stride < 1:
            self.close()
            raise JournalError("invalid journal header")
        self.stride = stride

    def frames(self):
        self._data.seek(HEADER.size)
        expected_sequence = 0
        previous = ZERO_RECEIPT
        last_time = 0
        while True:
            header = self._data.read(RECORD.size)
            if not header:
                break
            if len(header) != RECORD.size:
                raise JournalError("truncated journal frame header")
            sequence, logical_time, length, receipt = RECORD.unpack(header)
            if (sequence != expected_sequence or length > self.max_frame_bytes
                    or logical_time < last_time):
                raise JournalError("journal sequence, time, or frame size invalid")
            encoded = self._data.read(length)
            if len(encoded) != length:
                raise JournalError("truncated journal frame payload")
            try:
                payload = json.loads(encoded.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise JournalError("invalid journal payload encoding") from exc
            if not isinstance(payload, dict) or _canonical(payload) != encoded:
                raise JournalError("journal payload is not canonical")
            expected_receipt = _receipt(previous, sequence, logical_time, encoded)
            if receipt != expected_receipt:
                raise JournalError("journal receipt chain mismatch")
            yield JournalFrame(sequence, logical_time, payload, receipt)
            previous = receipt
            last_time = logical_time
            expected_sequence += 1

    def verify(self) -> int:
        count = 0
        expected_index = []
        with self.data_path.open("rb") as data:
            data.seek(HEADER.size)
            for frame in self.frames():
                offset = data.tell()
                # The reader cursor is independent; compute offsets from canonical frame size.
                encoded = _canonical(frame.payload)
                if frame.sequence % self.stride == 0:
                    expected_index.append((frame.sequence, frame.logical_time, offset))
                data.seek(RECORD.size + len(encoded), os.SEEK_CUR)
                count += 1
        actual = []
        # Verification must not close the reader-owned index handle: callers
        # commonly verify a prefix, recover semantic state, and then replay
        # from the same reader. Use a scoped independent cursor instead.
        with self.index_path.open("rb") as index:
            index.seek(HEADER.size)
            while True:
                raw = index.read(INDEX_ENTRY.size)
                if not raw:
                    break
                if len(raw) != INDEX_ENTRY.size:
                    raise JournalError("truncated journal index")
                actual.append(INDEX_ENTRY.unpack(raw))
        if actual != expected_index:
            raise JournalError("journal sparse index mismatch")
        return count

    def replay(self, handler: Callable[[JournalFrame], None], *,
               start_sequence: int = 0, stop_sequence: int | None = None) -> int:
        if type(start_sequence) is not int or start_sequence < 0:
            raise ValueError("start_sequence must be non-negative")
        if stop_sequence is not None and (type(stop_sequence) is not int or stop_sequence < start_sequence):
            raise ValueError("stop_sequence must be >= start_sequence")
        count = 0
        for frame in self.frames():
            if frame.sequence < start_sequence:
                continue
            if stop_sequence is not None and frame.sequence >= stop_sequence:
                break
            handler(frame)
            count += 1
        return count

    def close(self) -> None:
        for stream in (getattr(self, "_data", None), getattr(self, "_index", None)):
            if stream is not None and not stream.closed:
                stream.close()

    def __enter__(self) -> "JournalReader":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


__all__ = ["JournalError", "JournalFrame", "JournalCheckpoint", "JournalWriter", "JournalReader"]
