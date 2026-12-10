# Durable Artifact Publication Executor

## Purpose

FileVisor already has three complementary primitives:

- a receipt-chained binary event journal with verified replay and checkpoint-bounded resume;
- an immutable content-addressed object store with SHA-256 verification and atomic object publication;
- a prepared/committed/published operation ledger whose recovery never re-executes the operation.

This adapter composes those existing primitives into a structural durable effect-owner interface that can be used by a Virtual Layer execution stage.

It intentionally has a narrow effect: **publish a caller operation's stable association with an already-retained immutable artifact reference**. It does not turn the FileVisor journal into a generic exactly-once framework for arbitrary filesystem writes or network-side mutations.

## Structural interface

`ArtifactPublicationExecutor` implements:

```python
execute_or_replay(
    *,
    operation_id: str,
    intent_digest: str,
    intent_payload: Mapping[str, Any],
) -> ArtifactPublicationReceipt

verify_receipt(receipt: ArtifactPublicationReceipt) -> bool
```

The receipt exposes the fields expected by the structural Virtual Layer effect-owner protocol:

- `operation_id`: the outer caller or pipeline operation identity;
- `intent_digest`: a domain-separated digest of that identity and the complete intent;
- `effect_receipt_digest`: the publication receipt commitment;
- `result`: the exact artifact publication result;
- `executed_now`: whether the publication was first committed by this call.

The effect owner does not need to import the Virtual Layer package.

## Accepted intent and identity separation

The intent must contain an exact artifact reference under the `artifact` key.
It may also contain canonical JSON context such as source-ground and
target-ground fingerprints or an input commitment:

```json
{
  "artifact": {
    "schema": "filevisor.artifact-ref.v1",
    "sha256": "...",
    "byte_count": 123
  },
  "source_fp": "ground.before.v1",
  "target_fp": "ground.after.v1",
  "input_digest": "..."
}
```

All additional fields are retained in the operation descriptor and included
in the intent digest. The canonicalizer accepts JSON-compatible values with
exact string object keys, finite numbers, strict UTF-8, bounded nesting,
tuple/list normalization, and negative-zero normalization matching the
Virtual Layer's intent domain. Unsupported values are refused before the
operation journal is changed.

The executor independently recomputes the shared `vl.wal-intent.v1` digest
over the complete normalized payload and outer operation ID:

```text
SHA256(
  UTF8("vl.wal-intent.v1") || 0x00 ||
  canonicalJSON({"intent": normalized_payload, "op_id": operation_id})
)
```

The outer operation ID answers which pipeline request is being retried. The
semantic effect identity is the artifact's content address. Two distinct
caller operations may therefore publish the same immutable artifact without
creating a second object or changing its bytes. Reusing the same caller
operation ID with a different artifact, source ground, target ground, or input
commitment is refused.

## Durable transition and recovery

The adapter uses the existing FileVisor operation lifecycle:

```text
operation.prepared
    |
    v
operation.committed  -- result is a content-addressed ArtifactRef
    |
    v
operation.published  -- receipt delivery is ready for replay
```

The returned result contains the semantic effect identity and exact artifact reference. The journal stores metadata and the result artifact reference; it does not embed the artifact bytes.

The executor checkpoints after each state transition. Checkpoint files are written via a temporary file, flushed, fsynced, atomically replaced, and followed by a best-effort directory fsync.

On restart:

1. the checkpoint envelope and its digest are parsed and verified;
2. `JournalWriter.resume` verifies the checkpointed journal prefix and truncates only the suffix beyond that prefix;
3. `OperationLedger.recover` reconstructs prepared, committed, and published states without invoking work;
4. an uncommitted prepared operation re-asserts the content-addressed artifact reference and writes its commit;
5. a committed but unpublished operation completes publication without reapplying the artifact effect;
6. a published operation returns the same result and receipt.

An interruption after writing a commit event but before advancing the checkpoint intentionally rolls back to the last verified checkpoint. The retry may write the same logical commit event again; the referenced object itself remains immutable and the same SHA-256-addressed object is reused. The operation is not acknowledged as durably committed until its checkpoint is advanced.

An initial empty journal pair without a checkpoint is recoverable only if both files verify and contain no frames. A non-empty journal without a valid checkpoint is refused rather than guessed.

## Verification tests

`tests/test_artifact_publication_executor.py` exercises:

- repeated operation execution and replay after reconstructing a new executor instance;
- distinct outer operation IDs converging on one content-addressed effect identity;
- refusal to rebind one operation ID to another artifact;
- independent intent-digest verification;
- rejection of operation identities containing NUL;
- recovery from an initialized empty journal pair with a missing initial checkpoint;
- child-process termination before the commit event;
- child-process termination after the commit event but before its checkpoint;
- child-process termination after the commit checkpoint but before publication;
- child-process termination after the final publication checkpoint but before the caller receives the receipt.

The fault cases verify the recovered receipt, operation state and object-store byte count. They are process-termination tests over local filesystem storage, not proof against arbitrary hardware, hostile storage, or multi-host rollback.

## Trust and deployment limits

- **Single writer:** the executor's journal ownership and the artifact store's quota/locking are process-local. One process must own a given executor journal. A multi-process or multi-host shared executor needs an external lock, quota authority and current-state/anti-rollback mechanism.
- **Checkpoint authority:** the checkpoint digest detects modification, but not malicious rollback to an older valid checkpoint. A stronger deployment needs independent lineage or trusted high-water authority.
- **Effect scope:** the durable effect is the publication association to an immutable artifact in this ArtifactStore. It is not an exactly-once guarantee for arbitrary downstream writes.
- **Orphan objects:** if a process dies after storing an artifact but before committing its publication mapping, the immutable object may remain unreferenced. Repeating the same content address does not duplicate the object; garbage collection is a separate retention policy.
- **Source authority:** an artifact reference proves the bytes stored under that digest, not that a remote source has not changed. Source revision pins and observation receipts remain separate evidence and must still be validated before reusing observations.

## Integration

The adapter can be passed as the `effect_executor` of a Virtual Layer
`ContinuityStageSpec`. The builder can preserve the pipeline's exact source
and target ground fingerprints and an input commitment:

```python
stage = ContinuityStageSpec(
    stage_id="retain-observed-artifact",
    target_ground_fingerprint=target_ground,
    effect_executor=ArtifactPublicationExecutor(journal_root, artifact_store),
    effect_intent_builder=lambda current, source, target: {
        "artifact": current["artifact"],
        "source_fp": source,
        "target_fp": target,
        "input_digest": current["input_digest"],
    },
)
```

The outer operation ID, full builder payload and resource effect identity are
then bound independently: the outer WAL protects the pipeline retry identity,
while the FileVisor executor protects the content-addressed artifact
publication. The Virtual Layer owns the outer operation lifecycle; FileVisor
owns the artifact publication and its receipt. No cross-package import is
required.
