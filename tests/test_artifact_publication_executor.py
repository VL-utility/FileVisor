from __future__ import annotations

import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import textwrap
import unittest

from filevisor import (
    ArtifactPublicationExecutor,
    ArtifactPublicationReceipt,
    ArtifactStore,
    OperationLedgerError,
)
from filevisor.contracts import canonical_json, digest

WORKSPACE_ROOT = Path(__file__).resolve().parents[1]


def _intent(
    operation_id: str,
    artifact_ref: dict[str, object],
    **context: object,
) -> tuple[dict[str, object], str]:
    payload: dict[str, object] = {"artifact": artifact_ref, **context}
    value = digest(
        "vl.wal-intent.v1",
        {"intent": payload, "op_id": operation_id},
    )
    return payload, value


def _crash_worker(root: Path, store_root: Path, operation_id: str, mode: str) -> str:
    return textwrap.dedent(
        f"""
        import os, sys
        from pathlib import Path
        sys.path.insert(0, {str(WORKSPACE_ROOT / "src")!r})
        from filevisor import ArtifactPublicationExecutor, ArtifactStore
        from filevisor.contracts import digest

        root = Path({str(root)!r})
        store = ArtifactStore(Path({str(store_root)!r}))
        artifact = store.put(bytes.fromhex({b"immutable remote-backed object".hex()!r}))
        operation_id = {operation_id!r}
        payload = {{
            "artifact": artifact.to_dict(),
            "source_fp": "ground.before.v1",
            "target_fp": "ground.after.v1",
            "input_digest": "a" * 64,
        }}
        intent_digest = digest(
            "vl.wal-intent.v1",
            {{"intent": payload, "op_id": operation_id}},
        )
        executor = ArtifactPublicationExecutor(root, store)
        original_append = executor.journal.append
        original_save_checkpoint = executor._save_checkpoint
        checkpoint_saves = 0

        def interrupted_append(logical_time, event):
            if event.get("kind") == "operation.committed":
                if {mode!r} == "before_commit_event":
                    os._exit(81)
                result = original_append(logical_time, event)
                if {mode!r} == "after_commit_event":
                    os._exit(82)
                return result
            return original_append(logical_time, event)

        def interrupted_checkpoint():
            nonlocal checkpoint_saves
            checkpoint_saves += 1
            original_save_checkpoint()
            if {mode!r} == "after_commit_checkpoint" and checkpoint_saves == 2:
                os._exit(84)

        executor.journal.append = interrupted_append
        executor._save_checkpoint = interrupted_checkpoint
        executor.execute_or_replay(
            operation_id=operation_id,
            intent_digest=intent_digest,
            intent_payload=payload,
        )
        if {mode!r} == "after_checkpoint":
            os._exit(83)
        raise SystemExit("fault injection did not trigger")
        """
    )


class ArtifactPublicationExecutorTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.artifact_root = self.root / "objects"
        self.executor_root = self.root / "publication"
        self.store = ArtifactStore(self.artifact_root)
        self.object_bytes = b"immutable remote-backed object"
        self.artifact = self.store.put(self.object_bytes)

    def _execute(self, executor, operation_id: str, artifact_ref=None, **context):
        ref = self.artifact if artifact_ref is None else artifact_ref
        stage_context = {
            "source_fp": "ground.before.v1",
            "target_fp": "ground.after.v1",
            "input_digest": "a" * 64,
        }
        stage_context.update(context)
        payload, intent_digest = _intent(
            operation_id,
            ref.to_dict(),
            **stage_context,
        )
        receipt = executor.execute_or_replay(
            operation_id=operation_id,
            intent_digest=intent_digest,
            intent_payload=payload,
        )
        return receipt, payload, intent_digest

    def test_publication_is_stable_across_replay_and_process_reconstruction(self) -> None:
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        first, _, _ = self._execute(executor, "vl-stage:publish:17")
        self.assertIsInstance(first, ArtifactPublicationReceipt)
        self.assertTrue(first.executed_now)
        self.assertTrue(executor.verify_receipt(first))
        internal_id = executor._internal_operation_id(first.operation_id)
        self.assertEqual(executor.ledger._states[internal_id].status, "published")
        self.assertEqual(executor.ledger.pending_publications(), ())
        self.assertEqual(first.result["effect_identity"], self.artifact.sha256)
        self.assertEqual(self.store.get(self.artifact), self.object_bytes)
        bytes_after_first = self.store.used_bytes

        replay, _, _ = self._execute(executor, "vl-stage:publish:17")
        self.assertFalse(replay.executed_now)
        self.assertEqual(replay.result, first.result)
        self.assertEqual(replay.effect_receipt_digest, first.effect_receipt_digest)
        self.assertTrue(executor.verify_receipt(replay))
        self.assertEqual(self.store.used_bytes, bytes_after_first)
        executor.close()

        recovered_executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        recovered, _, _ = self._execute(recovered_executor, "vl-stage:publish:17")
        self.assertFalse(recovered.executed_now)
        self.assertEqual(recovered, replay)
        self.assertTrue(recovered_executor.verify_receipt(recovered))
        self.assertEqual(self.store.used_bytes, bytes_after_first)
        recovered_executor.close()

    def test_outer_operation_identity_is_distinct_from_content_effect_identity(self) -> None:
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        first, _, _ = self._execute(
            executor,
            "pipeline:A:stage:publish",
            source_fp="ground.before.A",
            target_fp="ground.after.A",
        )
        second, _, _ = self._execute(
            executor,
            "pipeline:B:stage:publish",
            source_fp="ground.before.B",
            target_fp="ground.after.B",
        )

        self.assertNotEqual(first.operation_id, second.operation_id)
        self.assertEqual(first.result["effect_identity"], second.result["effect_identity"])
        self.assertEqual(first.result, second.result)
        self.assertNotEqual(first.effect_receipt_digest, second.effect_receipt_digest)
        self.assertTrue(executor.verify_receipt(first))
        self.assertTrue(executor.verify_receipt(second))
        self.assertEqual(self.store.used_bytes, self.artifact.byte_count + len(canonical_json(first.result)))
        executor.close()

    def test_same_outer_identity_cannot_be_rebound_to_another_artifact(self) -> None:
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        self._execute(executor, "pipeline:stable-operation")
        other = self.store.put(b"a different immutable object")
        with self.assertRaises(OperationLedgerError):
            self._execute(executor, "pipeline:stable-operation", other)
        self.assertEqual(self.store.get(self.artifact), self.object_bytes)
        executor.close()

    def test_foreign_intent_digest_is_refused_before_publication(self) -> None:
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        payload = {"artifact": self.artifact.to_dict()}
        with self.assertRaises(OperationLedgerError):
            executor.execute_or_replay(
                operation_id="pipeline:digest-check",
                intent_digest="0" * 64,
                intent_payload=payload,
            )
        self.assertEqual(executor.ledger._states, {})
        executor.close()



    def test_receipt_verification_requires_the_retained_artifact(self) -> None:
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        receipt, _, _ = self._execute(executor, "pipeline:artifact-integrity")
        self.assertTrue(executor.verify_receipt(receipt))
        self.store._path_for(self.artifact.sha256).unlink()
        self.assertFalse(executor.verify_receipt(receipt))
        executor.close()

    def test_same_outer_identity_cannot_be_rebound_to_another_ground_context(self) -> None:
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        self._execute(
            executor,
            "pipeline:ground-bound-operation",
            source_fp="ground.source.A",
            target_fp="ground.target.A",
        )
        with self.assertRaises(OperationLedgerError):
            self._execute(
                executor,
                "pipeline:ground-bound-operation",
                source_fp="ground.source.B",
                target_fp="ground.target.B",
            )
        executor.close()

    def test_intent_digest_matches_the_shared_vl_domain_for_stage_context(self) -> None:
        operation_id = "pipeline:shared-domain"
        payload = {
            "artifact": self.artifact.to_dict(),
            "source_fp": "ground.source.v1",
            "target_fp": "ground.target.v1",
            "input_digest": "b" * 64,
        }
        expected = hashlib.sha256(
            b"vl.wal-intent.v1\\x00"
            + canonical_json({"intent": payload, "op_id": operation_id})
        ).hexdigest()
        self.assertEqual(
            digest("vl.wal-intent.v1", {"intent": payload, "op_id": operation_id}),
            expected,
        )
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        receipt = executor.execute_or_replay(
            operation_id=operation_id,
            intent_digest=expected,
            intent_payload=payload,
        )
        self.assertTrue(executor.verify_receipt(receipt))
        executor.close()

    def test_vl_canonical_normalization_is_used_for_complex_context(self) -> None:
        operation_id = "pipeline:canonical-stage-context"
        payload = {
            "artifact": self.artifact.to_dict(),
            "coordinates": (1, -0.0, [2, 3.5]),
        }
        normalized = {
            "artifact": self.artifact.to_dict(),
            "coordinates": [1, 0.0, [2, 3.5]],
        }
        expected = hashlib.sha256(
            b"vl.wal-intent.v1\\x00"
            + canonical_json({"intent": normalized, "op_id": operation_id})
        ).hexdigest()
        self.assertEqual(
            ArtifactPublicationExecutor._expected_intent_digest(
                operation_id, payload
            ),
            expected,
        )
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        receipt = executor.execute_or_replay(
            operation_id=operation_id,
            intent_digest=expected,
            intent_payload=payload,
        )
        self.assertTrue(executor.verify_receipt(receipt))
        executor.close()

    def test_intent_normalizer_rejects_non_string_keys_and_non_finite_numbers(self) -> None:
        with self.assertRaises(OperationLedgerError):
            ArtifactPublicationExecutor._expected_intent_digest(
                "pipeline:bad-keys",
                {"artifact": self.artifact.to_dict(), "bad": {1: "key"}},
            )
        with self.assertRaises(OperationLedgerError):
            ArtifactPublicationExecutor._expected_intent_digest(
                "pipeline:bad-number",
                {"artifact": self.artifact.to_dict(), "bad": float("nan")},
            )

    def test_operation_identity_rejects_embedded_nul(self) -> None:
        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        with self.assertRaises(OperationLedgerError):
            self._execute(executor, "pipeline\x00forged")
        self.assertEqual(executor.ledger._states, {})
        executor.close()



    def test_initial_empty_journal_pair_recovers_if_checkpoint_creation_was_interrupted(self) -> None:
        from filevisor.journal import JournalWriter

        self.executor_root.mkdir(parents=True, exist_ok=True)
        writer = JournalWriter(
            self.executor_root / "artifact-effects.fvjr",
            self.executor_root / "artifact-effects.fvji",
        )
        writer.close()

        executor = ArtifactPublicationExecutor(self.executor_root, self.store)
        receipt, _, _ = self._execute(executor, "pipeline:bootstrap-recovery")
        self.assertTrue(receipt.executed_now)
        self.assertTrue(executor.verify_receipt(receipt))
        executor.close()

    def test_crash_recovery_at_commit_and_checkpoint_boundaries(self) -> None:
        cases = (
            ("before_commit_event", 81, True),
            ("after_commit_event", 82, True),
            ("after_commit_checkpoint", 84, False),
            ("after_checkpoint", 83, False),
        )
        operation_id = "pipeline:process-recovery"
        payload, intent_digest = _intent(
            operation_id,
            self.artifact.to_dict(),
            source_fp="ground.before.v1",
            target_fp="ground.after.v1",
            input_digest="a" * 64,
        )
        result = {
            "schema": ArtifactPublicationExecutor._RESULT_SCHEMA,
            "effect_identity": self.artifact.sha256,
            "artifact": self.artifact.to_dict(),
        }
        expected_object_bytes = self.store.used_bytes + len(canonical_json(result))

        for mode, expected_exit, executed_on_recovery in cases:
            with self.subTest(mode=mode):
                executor_root = self.root / f"publication-{mode}"
                script = _crash_worker(
                    executor_root,
                    self.artifact_root,
                    operation_id,
                    mode,
                )
                helper = self.root / f"worker-{mode}.py"
                helper.write_text(script, encoding="utf-8")
                process = subprocess.run(
                    [sys.executable, str(helper)],
                    cwd=WORKSPACE_ROOT,
                    capture_output=True,
                    text=True,
                    timeout=30,
                    check=False,
                )
                self.assertEqual(process.returncode, expected_exit, process.stderr)

                recovered_executor = ArtifactPublicationExecutor(
                    executor_root,
                    self.store,
                )
                recovered = recovered_executor.execute_or_replay(
                    operation_id=operation_id,
                    intent_digest=intent_digest,
                    intent_payload=payload,
                )
                self.assertEqual(recovered.executed_now, executed_on_recovery)
                self.assertEqual(recovered.result, result)
                self.assertTrue(recovered_executor.verify_receipt(recovered))
                internal_id = recovered_executor._internal_operation_id(operation_id)
                self.assertEqual(
                    recovered_executor.ledger._states[internal_id].status,
                    "published",
                )
                self.assertEqual(recovered_executor.ledger.pending_publications(), ())
                self.assertEqual(self.store.used_bytes, expected_object_bytes)
                self.assertEqual(self.store.get(self.artifact), self.object_bytes)
                recovered_executor.close()


if __name__ == "__main__":
    unittest.main()
