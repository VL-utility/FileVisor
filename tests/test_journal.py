"""Tests for FileVisor's append-only journal and checkpoint recovery."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from filevisor.journal import (
    JournalCheckpoint, JournalError, JournalReader, JournalWriter,
)


class JournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.data = self.root / "events.fvjr"
        self.index = self.root / "events.fvji"

    def tearDown(self):
        self.temp.cleanup()

    def test_append_verify_replay_and_checkpoint_round_trip(self):
        with JournalWriter(self.data, self.index, stride=2) as writer:
            writer.append(10, {"kind": "plan", "id": "a"})
            writer.append(9, {"kind": "evidence", "digest": "abc"})
            checkpoint = writer.checkpoint()
            self.assertEqual(checkpoint.sequence, 2)
            self.assertEqual(checkpoint.last_time, 10)

        restored = JournalCheckpoint.from_dict(checkpoint.to_dict())
        seen = []
        with JournalReader(self.data, self.index) as reader:
            self.assertEqual(reader.verify(), 2)
            self.assertEqual(reader.replay(seen.append), 2)
        self.assertEqual([frame.sequence for frame in seen], [0, 1])
        self.assertEqual([frame.logical_time for frame in seen], [10, 10])
        self.assertEqual(restored.digest, checkpoint.digest)

    def test_reader_can_verify_repeatedly_then_replay(self):
        with JournalWriter(self.data, self.index, stride=2) as writer:
            writer.append(1, {"kind": "one"})
            writer.append(2, {"kind": "two"})
            writer.append(3, {"kind": "three"})

        seen = []
        with JournalReader(self.data, self.index) as reader:
            self.assertEqual(reader.verify(), 3)
            self.assertEqual(reader.verify(), 3)
            self.assertEqual(reader.replay(seen.append), 3)
            self.assertEqual(reader.verify(), 3)

        self.assertEqual(
            [frame.payload["kind"] for frame in seen],
            ["one", "two", "three"],
        )

    def test_resume_discards_uncommitted_suffix_and_continues_chain(self):
        with JournalWriter(self.data, self.index, stride=2) as writer:
            writer.append(1, {"kind": "observed", "range": [0, 8]})
            checkpoint = writer.checkpoint()
            writer.append(2, {"kind": "prepared", "operation": "op-1"})

        with JournalWriter.resume(self.data, self.index, checkpoint) as writer:
            frame = writer.append(3, {"kind": "committed", "operation": "op-1"})
            self.assertEqual(frame.sequence, 1)

        with JournalReader(self.data, self.index) as reader:
            self.assertEqual(reader.verify(), 2)
            frames = list(reader.frames())
        self.assertEqual([f.payload["kind"] for f in frames], ["observed", "committed"])

    def test_resume_discards_torn_uncommitted_tail(self):
        with JournalWriter(self.data, self.index, stride=1) as writer:
            writer.append(1, {"kind": "committed"})
            checkpoint = writer.checkpoint()
        with self.data.open("ab") as stream:
            stream.write(b"torn-frame")
        with self.index.open("ab") as stream:
            stream.write(b"partial")
        with JournalWriter.resume(self.data, self.index, checkpoint) as writer:
            writer.append(2, {"kind": "next"})
        with JournalReader(self.data, self.index) as reader:
            self.assertEqual(reader.verify(), 2)

    def test_modified_checkpoint_is_refused(self):
        with JournalWriter(self.data, self.index) as writer:
            writer.append(1, {"kind": "committed"})
            checkpoint = writer.checkpoint()
        modified = checkpoint.to_dict()
        modified["sequence"] = 2
        with self.assertRaises(JournalError):
            JournalWriter.resume(self.data, self.index, modified)

    def test_checkpoint_cannot_name_different_verified_prefix(self):
        with JournalWriter(self.data, self.index) as writer:
            writer.append(1, {"kind": "one"})
            checkpoint = writer.checkpoint()
        other_data = self.root / "other.fvjr"
        other_index = self.root / "other.fvji"
        with JournalWriter(other_data, other_index) as writer:
            writer.append(1, {"kind": "different"})
        with self.assertRaises(JournalError):
            JournalWriter.resume(other_data, other_index, checkpoint)

    def test_tampered_payload_breaks_receipt_chain(self):
        with JournalWriter(self.data, self.index) as writer:
            writer.append(1, {"kind": "committed"})
        raw = bytearray(self.data.read_bytes())
        raw[-2] ^= 1
        self.data.write_bytes(raw)
        with JournalReader(self.data, self.index) as reader:
            with self.assertRaises(JournalError):
                reader.verify()

    def test_replay_is_observational_and_does_not_dispatch_operations(self):
        calls = []
        with JournalWriter(self.data, self.index) as writer:
            writer.append(1, {"kind": "operation.committed", "operation": "write-file"})
        with JournalReader(self.data, self.index) as reader:
            reader.replay(calls.append)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0].payload["operation"], "write-file")
        # The journal returns an event; it has no executor or side-effect callback.

    def test_frame_size_is_bounded(self):
        with JournalWriter(self.data, self.index, max_frame_bytes=16) as writer:
            with self.assertRaises(JournalError):
                writer.append(1, {"payload": "x" * 64})


if __name__ == "__main__":
    unittest.main()
