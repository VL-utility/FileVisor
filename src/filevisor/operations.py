"""Idempotent commit ledger for deterministic operations.

The ledger records operation authority and result delivery separately. It never
executes an operation during recovery; a committed result can be read and
republished without re-entering the interpreter that produced it.
"""
from __future__ import annotations
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from typing import Any, Callable, Mapping
from .artifacts import ArtifactRef, ArtifactStore, ArtifactStoreError
from .contracts import canonical_json, digest
from .journal import JournalCheckpoint, JournalReader, JournalWriter

_HEX = re.compile(r"[0-9a-f]{64}\Z")
_PREPARED = "operation.prepared"
_COMMITTED = "operation.committed"
_PUBLISHED = "operation.published"

class OperationLedgerError(ValueError):
    """Invalid operation identity, transition, or recovered history."""

class OperationResultUnavailable(OperationLedgerError):
    """A committed result artifact is missing or corrupt."""

def operation_identity(namespace: str, idempotency_key: str) -> str:
    if not isinstance(namespace,str) or not namespace or len(namespace)>128:
        raise ValueError("namespace must be a non-empty string of at most 128 characters")
    if not isinstance(idempotency_key,str) or not idempotency_key or len(idempotency_key)>512:
        raise ValueError("idempotency_key must be a non-empty string of at most 512 characters")
    return digest("filevisor.operation-id.v1",{"namespace":namespace,"key":idempotency_key})

@dataclass(frozen=True)
class OperationState:
    operation_id: str
    descriptor_digest: str
    descriptor: Mapping[str,Any]
    status: str
    result: ArtifactRef | None = None

class OperationLedger:
    """Append-only prepared/committed/published state machine for pure operations."""
    def __init__(self,journal:JournalWriter,artifacts:ArtifactStore):
        if not isinstance(journal,JournalWriter): raise TypeError("journal must be JournalWriter")
        if not isinstance(artifacts,ArtifactStore): raise TypeError("artifacts must be ArtifactStore")
        self.journal=journal
        self.artifacts=artifacts
        self._states:dict[str,OperationState]={}

    def prepare(self,namespace,idempotency_key,descriptor,*,logical_time:int)->OperationState:
        op_id=operation_identity(namespace,idempotency_key)
        if not isinstance(descriptor,Mapping): raise TypeError("descriptor must be a mapping")
        try:
            body=dict(descriptor)
            descriptor_digest=digest("filevisor.operation-descriptor.v1",body)
        except (TypeError,ValueError) as exc: raise OperationLedgerError("descriptor is not canonical JSON") from exc
        if type(logical_time) is not int or logical_time<0: raise ValueError("logical_time must be non-negative")
        existing=self._states.get(op_id)
        if existing is not None:
            if existing.descriptor_digest!=descriptor_digest:
                raise OperationLedgerError("idempotency key reused for a different operation")
            return existing
        state=OperationState(op_id,descriptor_digest,body,"prepared")
        self.journal.append(logical_time,{"kind":_PREPARED,"operation_id":op_id,
            "descriptor_digest":descriptor_digest,"descriptor":body})
        self._states[op_id]=state
        return state

    def commit(self,operation_id:str,result:bytes,*,logical_time:int)->OperationState:
        if not isinstance(operation_id,str) or not _HEX.fullmatch(operation_id):
            raise ValueError("operation_id must be a SHA-256 identity")
        if not isinstance(result,bytes): raise TypeError("operation result must be bytes")
        if type(logical_time) is not int or logical_time<0: raise ValueError("logical_time must be non-negative")
        state=self._states.get(operation_id)
        if state is None: raise OperationLedgerError("operation must be prepared before commit")
        if state.status in ("committed","published"):
            if state.result is None or self.artifacts.get(state.result)!=result:
                raise OperationLedgerError("committed operation cannot be assigned a different result")
            return state
        ref=self.artifacts.put(result)
        self.journal.append(logical_time,{"kind":_COMMITTED,"operation_id":operation_id,
            "result":ref.to_dict()})
        committed=OperationState(state.operation_id,state.descriptor_digest,state.descriptor,"committed",ref)
        self._states[operation_id]=committed
        return committed

    def publish(self,operation_id:str,*,logical_time:int)->OperationState:
        if type(logical_time) is not int or logical_time<0: raise ValueError("logical_time must be non-negative")
        state=self._states.get(operation_id)
        if state is None or state.status=="prepared":
            raise OperationLedgerError("only a committed operation can be published")
        if state.status=="published": return state
        self.journal.append(logical_time,{"kind":_PUBLISHED,"operation_id":operation_id,
            "result_digest":state.result.sha256})
        published=OperationState(state.operation_id,state.descriptor_digest,state.descriptor,"published",state.result)
        self._states[operation_id]=published
        return published

    def read_committed_result(self,operation_id:str)->bytes:
        state=self._states.get(operation_id)
        if state is None or state.status not in ("committed","published") or state.result is None:
            raise OperationLedgerError("operation has no committed result")
        try: return self.artifacts.get(state.result)
        except Exception as exc: raise OperationResultUnavailable("committed result artifact is unavailable") from exc

    def pending_publications(self)->tuple[OperationState,...]:
        return tuple(s for s in self._states.values() if s.status=="committed")

    @classmethod
    def recover(cls,reader:JournalReader,journal:JournalWriter,artifacts:ArtifactStore):
        """Reconstruct ledger state from verified events; never invoke operations."""
        if not isinstance(reader,JournalReader): raise TypeError("reader must be JournalReader")
        reader.verify()
        ledger=cls(journal,artifacts)
        for frame in reader.frames():
            payload=frame.payload
            kind=payload.get("kind")
            if kind not in (_PREPARED,_COMMITTED,_PUBLISHED): continue
            op_id=payload.get("operation_id")
            if not isinstance(op_id,str) or not _HEX.fullmatch(op_id):
                raise OperationLedgerError("journal contains invalid operation identity")
            state=ledger._states.get(op_id)
            if kind==_PREPARED:
                if set(payload)!={"kind","operation_id","descriptor_digest","descriptor"}:
                    raise OperationLedgerError("prepared event schema mismatch")
                descriptor=payload["descriptor"]
                if not isinstance(descriptor,Mapping): raise OperationLedgerError("prepared descriptor invalid")
                calculated=digest("filevisor.operation-descriptor.v1",dict(descriptor))
                if calculated!=payload["descriptor_digest"]: raise OperationLedgerError("prepared descriptor digest mismatch")
                if state is not None:
                    if state.descriptor_digest!=calculated: raise OperationLedgerError("conflicting prepare events")
                    continue
                ledger._states[op_id]=OperationState(op_id,calculated,dict(descriptor),"prepared")
            elif kind==_COMMITTED:
                if set(payload)!={"kind","operation_id","result"} or state is None:
                    raise OperationLedgerError("commit without a valid prepare")
                ref=ArtifactRef.from_dict(payload["result"])
                if state.status!="prepared": raise OperationLedgerError("duplicate or out-of-order commit")
                ledger._states[op_id]=OperationState(op_id,state.descriptor_digest,state.descriptor,"committed",ref)
            else:
                if set(payload)!={"kind","operation_id","result_digest"} or state is None or state.status!="committed":
                    raise OperationLedgerError("publish without exactly one commit")
                if state.result.sha256!=payload["result_digest"]:
                    raise OperationLedgerError("published result identity mismatch")
                ledger._states[op_id]=OperationState(op_id,state.descriptor_digest,state.descriptor,"published",state.result)
        return ledger


@dataclass(frozen=True)
class ArtifactPublicationReceipt:
    """Structural durable-effect receipt for one immutable FileVisor artifact publication."""

    operation_id: str
    intent_digest: str
    effect_receipt_digest: str
    result: dict[str, Any]
    executed_now: bool


class ArtifactPublicationExecutor:
    """Durably bind caller operations to verified content-addressed artifacts.

    The resource effect is the committed publication mapping from one outer
    operation ID to an immutable ArtifactRef. The artifact itself is already
    present in ArtifactStore; content addressing makes its re-assertion
    idempotent. The operation journal durably records the caller binding and
    result receipt, while the artifact bytes remain outside the journal.

    One process must own this writer. ArtifactStore enforces quotas and thread
    serialization locally, but does not provide a multi-process lock or
    distributed quota authority.
    """

    _NAMESPACE = "filevisor.vl-artifact-publication.v1"
    _DESCRIPTOR_SCHEMA = "filevisor.artifact-publication-descriptor.v1"
    _RESULT_SCHEMA = "filevisor.artifact-publication-result.v1"
    _RECEIPT_DOMAIN = "filevisor.artifact-publication-receipt.v1"

    def __init__(
        self,
        root: str | Path,
        artifacts: ArtifactStore,
        *,
        clock: Callable[[], int] | None = None,
    ) -> None:
        if not isinstance(artifacts, ArtifactStore):
            raise TypeError("artifacts must be an ArtifactStore")
        if clock is not None and not callable(clock):
            raise TypeError("clock must be callable")
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.artifacts = artifacts
        self._clock = time.time_ns if clock is None else clock
        self._lock = threading.RLock()
        self.data_path = self.root / "artifact-effects.fvjr"
        self.index_path = self.root / "artifact-effects.fvji"
        self.checkpoint_path = self.root / "artifact-effects.checkpoint.json"

        present = (
            self.data_path.exists(),
            self.index_path.exists(),
            self.checkpoint_path.exists(),
        )
        if not any(present):
            self.journal = JournalWriter(self.data_path, self.index_path)
            self.ledger = OperationLedger(self.journal, self.artifacts)
            self._logical_time = 0
            self._save_checkpoint()
            return
        # A process may die after creating and fsyncing the empty journal
        # pair but before the initial checkpoint is atomically published. That
        # state is safely recoverable only when both files verify and contain
        # no records; any non-empty prefix without a checkpoint is ambiguous.
        if present[0] and present[1] and not present[2]:
            with JournalReader(self.data_path, self.index_path) as reader:
                if reader.verify() != 0:
                    raise OperationLedgerError(
                        "non-empty artifact publication journal has no checkpoint"
                    )
            checkpoint = JournalCheckpoint.create(
                self.data_path.stat().st_size,
                self.index_path.stat().st_size,
                0,
                0,
                b"\x00" * 32,
            )
            self.journal = JournalWriter.resume(
                self.data_path, self.index_path, checkpoint
            )
            self.ledger = OperationLedger(self.journal, self.artifacts)
            self._logical_time = 0
            self._save_checkpoint()
            return
        if not all(present):
            raise OperationLedgerError(
                "artifact publication journal, index and checkpoint must exist together"
            )

        try:
            raw_checkpoint = self.checkpoint_path.read_bytes()
            checkpoint_value = json.loads(raw_checkpoint.decode("utf-8"))
            if canonical_json(checkpoint_value) != raw_checkpoint:
                raise OperationLedgerError("artifact publication checkpoint is not canonical JSON")
            checkpoint = JournalCheckpoint.from_dict(checkpoint_value)
            self.journal = JournalWriter.resume(
                self.data_path, self.index_path, checkpoint
            )
            with JournalReader(self.data_path, self.index_path) as reader:
                reader.verify()
                frames = list(reader.frames())
                self.ledger = OperationLedger.recover(
                    reader, self.journal, self.artifacts
                )
            self._logical_time = 0 if not frames else frames[-1].logical_time
            # Re-persist the exact verified recovery frontier.
            self._save_checkpoint()
        except Exception:
            journal = getattr(self, "journal", None)
            if journal is not None:
                journal.close()
            raise

    @staticmethod
    def _internal_operation_id(operation_id: str) -> str:
        key = digest(
            "filevisor.vl-operation-key.v1",
            {"operation_id": operation_id},
        )
        return operation_identity(ArtifactPublicationExecutor._NAMESPACE, key)

    def _next_logical_time(self) -> int:
        value = self._clock()
        if type(value) is not int or value < 0:
            raise OperationLedgerError("artifact publication clock must return a non-negative integer")
        self._logical_time = max(self._logical_time + 1, value)
        if self._logical_time > (1 << 64) - 1:
            raise OperationLedgerError("artifact publication logical time exceeds journal range")
        return self._logical_time

    def _save_checkpoint(self) -> None:
        checkpoint = self.journal.checkpoint()
        encoded = canonical_json(checkpoint.to_dict())
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=".artifact-effects-checkpoint-",
            dir=self.root,
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, self.checkpoint_path)
            self._fsync_directory(self.root)
        except Exception:
            temporary.unlink(missing_ok=True)
            raise

    @staticmethod
    def _fsync_directory(path: Path) -> None:
        try:
            descriptor = os.open(path, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(descriptor)
        except OSError:
            pass
        finally:
            os.close(descriptor)

    @staticmethod
    def _validate_operation_id(operation_id: str) -> None:
        if (
            type(operation_id) is not str
            or not operation_id
            or len(operation_id) > 1024
            or "\x00" in operation_id
        ):
            raise OperationLedgerError("operation_id must be a bounded non-empty string")

    @classmethod
    def _canonical_intent_value(cls, value: Any, depth: int = 0) -> Any:
        """Match VL's canonical JSON value domain for cross-repository digests."""
        if depth > 32:
            raise OperationLedgerError("artifact publication intent exceeds canonical JSON nesting depth")
        if value is None or type(value) in (bool, int):
            return value
        if type(value) is float:
            if not math.isfinite(value):
                raise OperationLedgerError("artifact publication intent contains a non-finite number")
            return 0.0 if value == 0.0 else value
        if type(value) is str:
            try:
                value.encode("utf-8", errors="strict")
            except UnicodeError as exc:
                raise OperationLedgerError("artifact publication intent contains invalid UTF-8") from exc
            return value
        if isinstance(value, (list, tuple)):
            return [cls._canonical_intent_value(item, depth + 1) for item in value]
        if isinstance(value, Mapping):
            normalized: dict[str, Any] = {}
            for key, item in value.items():
                if type(key) is not str:
                    raise OperationLedgerError("artifact publication intent object keys must be strings")
                try:
                    key.encode("utf-8", errors="strict")
                except UnicodeError as exc:
                    raise OperationLedgerError("artifact publication intent key contains invalid UTF-8") from exc
                normalized[key] = cls._canonical_intent_value(item, depth + 1)
            return normalized
        raise OperationLedgerError(
            f"artifact publication intent contains unsupported type {type(value).__name__}"
        )

    @classmethod
    def _normalize_intent_payload(
        cls, intent_payload: Any
    ) -> tuple[ArtifactRef, dict[str, Any]]:
        if not isinstance(intent_payload, Mapping) or "artifact" not in intent_payload:
            raise OperationLedgerError(
                "artifact publication intent must contain an artifact reference"
            )
        normalized = cls._canonical_intent_value(intent_payload)
        if not isinstance(normalized, dict):
            raise OperationLedgerError("artifact publication intent must be an object")
        try:
            artifact = ArtifactRef.from_dict(normalized["artifact"])
        except (ArtifactStoreError, TypeError, ValueError) as exc:
            raise OperationLedgerError("artifact publication reference is invalid") from exc
        # Reconstruct the reference through the public schema to ensure the
        # committed descriptor contains no caller-specific Mapping subclass.
        normalized["artifact"] = artifact.to_dict()
        return artifact, normalized

    @classmethod
    def _expected_intent_digest(
        cls, operation_id: str, intent_payload: Mapping[str, Any]
    ) -> str:
        normalized = cls._canonical_intent_value(intent_payload)
        return digest(
            "vl.wal-intent.v1",
            {"intent": normalized, "op_id": operation_id},
        )

    @classmethod
    def _descriptor(
        cls,
        operation_id: str,
        intent_digest: str,
        artifact: ArtifactRef,
        intent_payload: Mapping[str, Any],
    ) -> dict[str, Any]:
        return {
            "schema": cls._DESCRIPTOR_SCHEMA,
            "operation_id": operation_id,
            "intent_digest": intent_digest,
            "effect_identity": artifact.sha256,
            "artifact": artifact.to_dict(),
            "intent_payload": dict(intent_payload),
        }

    @classmethod
    def _result(cls, artifact: ArtifactRef) -> dict[str, Any]:
        return {
            "schema": cls._RESULT_SCHEMA,
            "effect_identity": artifact.sha256,
            "artifact": artifact.to_dict(),
        }

    @classmethod
    def _receipt_digest(
        cls, operation_id: str, intent_digest: str, result: Mapping[str, Any]
    ) -> str:
        return digest(
            cls._RECEIPT_DOMAIN,
            {
                "operation_id": operation_id,
                "intent_digest": intent_digest,
                "effect_identity": result["effect_identity"],
                "result": dict(result),
            },
        )

    def execute_or_replay(
        self, *, operation_id: str, intent_digest: str, intent_payload: Any
    ) -> ArtifactPublicationReceipt:
        """Verify and commit an artifact publication under a stable outer operation ID."""
        self._validate_operation_id(operation_id)
        if type(intent_digest) is not str or not _HEX.fullmatch(intent_digest):
            raise OperationLedgerError("intent_digest must be a SHA-256 identity")
        artifact, normalized_payload = self._normalize_intent_payload(intent_payload)
        expected_digest = self._expected_intent_digest(operation_id, normalized_payload)
        if intent_digest != expected_digest:
            raise OperationLedgerError("artifact publication intent digest mismatch")

        # Resolve and verify the object before creating a publication event.
        self.artifacts.get(artifact)
        descriptor = self._descriptor(
            operation_id, intent_digest, artifact, normalized_payload
        )
        idempotency_key = digest(
            "filevisor.vl-operation-key.v1",
            {"operation_id": operation_id},
        )
        with self._lock:
            state = self.ledger.prepare(
                self._NAMESPACE,
                idempotency_key,
                descriptor,
                logical_time=self._next_logical_time(),
            )
            self._save_checkpoint()

            if state.status in ("committed", "published"):
                result_bytes = self.ledger.read_committed_result(state.operation_id)
                result = self._decode_result(result_bytes)
                if state.status == "committed":
                    # Finish a result publication interrupted after commit but
                    # before the publication frontier was checkpointed.
                    self.ledger.publish(
                        state.operation_id,
                        logical_time=self._next_logical_time(),
                    )
                    self._save_checkpoint()
                receipt = ArtifactPublicationReceipt(
                    operation_id,
                    intent_digest,
                    self._receipt_digest(operation_id, intent_digest, result),
                    result,
                    False,
                )
                if not self.verify_receipt(receipt):
                    raise OperationLedgerError("recovered artifact publication receipt failed verification")
                return receipt

            if state.status != "prepared":
                raise OperationLedgerError("artifact publication has an unknown ledger phase")
            result = self._result(artifact)
            self.ledger.commit(
                state.operation_id,
                canonical_json(result),
                logical_time=self._next_logical_time(),
            )
            self._save_checkpoint()
            self.ledger.publish(
                state.operation_id,
                logical_time=self._next_logical_time(),
            )
            self._save_checkpoint()
            receipt = ArtifactPublicationReceipt(
                operation_id,
                intent_digest,
                self._receipt_digest(operation_id, intent_digest, result),
                result,
                True,
            )
            if not self.verify_receipt(receipt):
                raise OperationLedgerError("new artifact publication receipt failed verification")
            return receipt

    @classmethod
    def _decode_result(cls, encoded: bytes) -> dict[str, Any]:
        try:
            value = json.loads(encoded.decode("utf-8"))
            if not isinstance(value, dict) or canonical_json(value) != encoded:
                raise ValueError("result is not canonical")
            if set(value) != {"schema", "effect_identity", "artifact"}:
                raise ValueError("result schema mismatch")
            if value["schema"] != cls._RESULT_SCHEMA:
                raise ValueError("unsupported result schema")
            artifact = ArtifactRef.from_dict(value["artifact"])
            if value["effect_identity"] != artifact.sha256:
                raise ValueError("effect identity and artifact digest disagree")
            return value
        except (ArtifactStoreError, UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
            raise OperationResultUnavailable("committed artifact publication result is invalid") from exc

    def verify_receipt(self, receipt: Any) -> bool:
        """Verify a receipt against the recovered operation binding and retained object."""
        with self._lock:
            return self._verify_receipt_locked(receipt)

    def _verify_receipt_locked(self, receipt: Any) -> bool:
        try:
            operation_id = receipt.operation_id
            intent_digest = receipt.intent_digest
            effect_receipt_digest = receipt.effect_receipt_digest
            result = receipt.result
            if (
                type(operation_id) is not str
                or type(intent_digest) is not str
                or not _HEX.fullmatch(intent_digest)
                or type(effect_receipt_digest) is not str
                or not _HEX.fullmatch(effect_receipt_digest)
                or type(receipt.executed_now) is not bool
                or not isinstance(result, Mapping)
            ):
                return False
            self._validate_operation_id(operation_id)
            internal_id = self._internal_operation_id(operation_id)
            state = self.ledger._states.get(internal_id)
            if state is None or state.status not in ("committed", "published"):
                return False
            descriptor = state.descriptor
            if not isinstance(descriptor, Mapping) or set(descriptor) != {
                "schema", "operation_id", "intent_digest", "effect_identity",
                "artifact", "intent_payload",
            }:
                return False
            if descriptor["schema"] != self._DESCRIPTOR_SCHEMA:
                return False
            if descriptor["operation_id"] != operation_id or descriptor["intent_digest"] != intent_digest:
                return False
            artifact, normalized_payload = self._normalize_intent_payload(
                descriptor["intent_payload"]
            )
            if descriptor["artifact"] != artifact.to_dict():
                return False
            if descriptor["effect_identity"] != artifact.sha256:
                return False
            expected_intent = self._expected_intent_digest(
                operation_id, normalized_payload
            )
            if expected_intent != intent_digest:
                return False
            stored = self._decode_result(self.ledger.read_committed_result(internal_id))
            if stored != dict(result) or stored != self._result(artifact):
                return False
            self.artifacts.get(artifact)
            return (
                effect_receipt_digest
                == self._receipt_digest(operation_id, intent_digest, stored)
            )
        except (ArtifactStoreError, AttributeError, KeyError, TypeError, ValueError, OSError):
            return False

    def close(self) -> None:
        with self._lock:
            self.journal.close()

    def __enter__(self) -> "ArtifactPublicationExecutor":
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        self.close()


__all__=["OperationLedgerError","OperationResultUnavailable","OperationState","OperationLedger","operation_identity","ArtifactPublicationReceipt","ArtifactPublicationExecutor"]
