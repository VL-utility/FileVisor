# Headless Runtime, Durable State, and Recovery

## Status

Architecture direction accepted for the next FileVisor construction phase. This document extends the range-observation runtime into a general-purpose, headless I/O environment. It is a design contract, not a claim that the complete runtime or recovery protocol is already implemented.

## 1. Product model

FileVisor is the intermediary runtime between an application or interpreter and information that remains hosted elsewhere.

The application expresses an intention. FileVisor resolves that intention into qualified source operations, acquires only the evidence needed, supplies a stream or virtual view to the interpreter, and records enough provenance to explain and—where safe—resume the work.

```text
 application / interpreter
          |
          | intention, read, navigate, query
          v
 +---------------------------+
 |       FileVisor            |
 |                            |
 | admission + capability     |
 | intent / plan compiler     |
 | source and revision map    |
 | observation scheduler      |
 | stream / virtual I/O       |
 | interpreter adapters       |
 | journal + recovery manager |
 | explicit artifact store    |
 +---------------------------+
          |
          | bounded, verified I/O
          v
 remote files / object stores / query services
```

This is a headless operating environment in the architectural sense: it owns the I/O boundary, resource policy, source addressing, operation lifecycle, and recoverable session state. It is not yet a general operating system, kernel, filesystem, or arbitrary process sandbox. Those terms should not imply POSIX compatibility or arbitrary code execution.

## 2. Replace download semantics, not useful file semantics

A conventional download materializes a remote object as a local file before an application can use it. FileVisor should instead provide a remote-backed resource handle to a compatible interpreter.

The handle may expose:
- metadata and revision identity;
- bounded random reads or sequential streams;
- format-aware logical access (page, row group, column, tensor, field, region);
- query or transformation capabilities exposed by the source;
- receipts and explicit retention controls.

The interpreter sees the interface it needs, not necessarily a local copy. Some formats and tasks still require reading most or all bytes. FileVisor must make that cost visible rather than promising magical partial access.

A compatibility export remains available: an application can explicitly request that a complete representation or a selected derived result be materialized. Export is an intentional operation with its own budget, destination, receipt, and retention decision—not the default path.

## 3. The state model

A recoverable session is not a process and not a connection. It is a versioned lineage of declared state and evidence.

Represent a session conceptually as:

`Session = (identity, intent, plan, source pins, observations, interpreter state, journal, artifacts, checkpoint)`

These components have different authorities and lifetimes:

| State plane | Contents | Recovery rule |
|---|---|---|
| Intent and plan | Requested outcome, admitted operations, dependency graph, policy and budget | Restore only if schema, policy, and capability identities still validate |
| Source pins | Source identity, revision validator, logical/physical address map | Revalidate remote revision before new reads; never assume a URL alone is immutable |
| Observation ledger | Exact ranges/queries, bytes digests, receipts, scope, resource accounting | Reuse retained observations only when source revision and evidence digest match |
| Interpreter state | Parser cursor, decoder state, query state, model/runtime state, open logical objects | Restore only against the exact interpreter/schema/backend profile or a declared migration |
| Execution journal | Operation identities, committed pure results, effect state, stream sequence/cursors | Replay committed operations without repeating their effects |
| Artifacts | Explicitly retained output, derived indexes, selected windows, snapshots | Content-addressed, revision-linked, independently inspectable |
| Checkpoint | A consistent cut across the state required to continue | Verify before exposing restored runtime state |

The source itself is not session state. It remains remote and authoritative. An observation is evidence about one source revision and scope; it is not a claim that the whole source has been copied.

## 4. Operation lifecycle and replay semantics

Every operation should have a stable identity derived from the session lineage, operation contract/version, input commitments, relevant source pins, and predecessor state. Its journal lifecycle is:

1. **Proposed** — typed intention and input commitment exist.
2. **Admitted** — current capability, policy, budget, and source access checks pass.
3. **Observed** — exact external evidence is acquired and receipted.
4. **Prepared** — interpreter inputs and expected output contract are fixed.
5. **Executed** — the local or remote interpreter performs the operation.
6. **Committed** — the semantic result/effect identity is durably recorded.
7. **Published** — the result is delivered to the consumer and delivery progress is recorded.

A retry must distinguish at least three cases:

- **Committed, not published:** return the committed result and finish publication; do not execute again.
- **Observed, not executed:** reuse the observation only if its source revision, scope, digest, and policy remain valid; otherwise re-observe.
- **Not committed:** execution may be attempted, subject to replay safety and current admission.

Pure deterministic operations can be recomputed, but a verified committed result should normally be replayed. External side effects require an effect owner with a durable idempotency/commit contract. A FileVisor journal alone cannot make an arbitrary remote write exactly-once.

FileVisor now includes an ArtifactPublicationExecutor over its existing
content-addressed artifact store and receipt-chained operation journal. It
durably binds an outer operation identity to an already-retained immutable
artifact and can replay that publication receipt after process recovery.
This is an effect-owner contract for content-addressed artifact publication
only; it does not provide exactly-once semantics for arbitrary file writes
or downstream remote effects. See
[Durable Artifact Publication Executor](DURABLE_ARTIFACT_PUBLICATION_EXECUTOR.md).

Transport duplicate detection and semantic operation replay are separate ledgers. A frame can be new to a restarted consumer while representing an operation already committed by the producer. Do not conflate transport sequence numbers, operation identities, and source revisions.

## 5. Checkpoints are consistent cuts, not memory dumps

A checkpoint must capture a mutually consistent boundary across the state planes that are necessary for continuation. It should include bounded references to large content, not embed a complete remote file or unbounded model state.

Minimum checkpoint envelope:
- schema and runtime compatibility version;
- stable session identity and monotonically advancing lineage revision;
- predecessor checkpoint digest;
- exact intent, plan, dependency frontier, and operation identities;
- source identities and revision pins;
- observation receipt references and retained-object digests;
- interpreter/backend implementation profile and serializable state references;
- journal commit frontier and pending publication/retry events;
- stream/channel cursors and acknowledgement state where applicable;
- artifact manifest and retention policy;
- resource counters and limits;
- canonical payload digest.

Restore order:
1. Parse and verify the checkpoint envelope and schema.
2. Verify its predecessor/lineage relationship and select the authoritative committed revision.
3. Verify artifact and retained-observation references.
4. Revalidate source revisions before any new external read.
5. Reconstruct interpreter state under the exact admitted backend profile.
6. Reconstruct the dependency frontier and pending operation/event identities.
7. Re-authorize pending operations against current capabilities and policy.
8. Rebind fresh transports; old sockets, file descriptors, and process-local objects are never restored as though still alive.
9. Replay committed-but-undelivered results from the journal; execute only uncommitted work.
10. Publish a recovery receipt describing what was restored, replayed, revalidated, or refused.

A checkpoint digest detects modification, not authenticity, freshness, or anti-rollback. If multiple writers or hosts can advance one session, current-state selection requires an independent authority/lineage mechanism (for example, the existing E-CPU quorum-backed recovery lineage), not a local maximum revision or mutable `latest` pointer.

## 6. Retention: save what matters

Retention is an explicit policy with distinct artifact classes:

- **No retention:** stream results and discard transient buffers after use.
- **Session cache:** retain bounded observations for the active session only.
- **Derived memory:** retain indexes, parsed structure, embeddings, query plans, and receipts without necessarily retaining source bytes.
- **Selected evidence:** retain specific byte windows or query results with source/revision/scope provenance.
- **Checkpoint:** retain enough interpreter and journal state to resume a session.
- **Export:** intentionally materialize a selected result or the complete source representation.

These are not interchangeable. A checkpoint that references an observation does not preserve that observation unless the artifact store retains it. A derived index is not a substitute for source evidence unless its provenance and reconstruction limits are explicit. A saved result does not imply the original source is available forever.

Every retained artifact is immutable/content-addressed and records its dependencies. Quotas, encryption, access control, deletion, and source revision invalidation are first-class policies. Stateless operation remains the default.

## 7. Borrowing the active repositories' recovery work

The strongest existing precedent is E-CPU's separation of state publication, execution replay, and transport recovery:

- **TrajectoryWriter / TrajectoryReader:** append-only event frames, receipt chaining, sparse time index, verified replay, and a checkpointed append boundary. This is a natural foundation for a FileVisor operation/event journal.
- **Transit / Hypervisor execution ledger:** operation identity and committed-effect replay prevent a retransmitted operation from entering the replacement backend again. This is the semantic execution boundary FileVisor needs.
- **NavigableComputationCheckpoint:** combines runtime/session state, request and response channels, evidence catalogue, route, retry event, and computation DAG in one digest-bound recovery envelope. This is the model for a consistent FileVisor session cut.
- **Requester/receiver and joint-process recovery:** prove that either side, or both sides, can be terminated and reconstructed in fresh interpreters while preserving pending sequence state and avoiding duplicate backend execution.
- **Computational Sessions and State (M3):** separates immutable state objects from session lineage and current-state authority. It uses compare-and-swap on the expected revision and checkpoint digest, and an independent quorum-backed high-water mark instead of trusting a mutable latest pointer.
- **Qualified generated Ground checkpoints:** reconstruct and verify the exact mathematical/observational prefix without contacting prior hosts or re-executing stored stages.

These are complementary, not one universal checkpoint format. FileVisor should reuse their contracts/adapters where possible and keep source-specific observation validity separate from interpreter execution replay.

The proof boundaries matter. Existing crash tests use local durable storage and deterministic/pure operations. They do not by themselves prove power-loss durability, malicious-storage authenticity, rollback resistance, or exactly-once arbitrary external side effects.

## 8. New invariants for FileVisor

1. **No-download default:** interpreters receive remote-backed streams/handles; complete materialization is explicit.
2. **Source authority:** remote source remains authoritative; FileVisor only claims the exact observations it has evidence for.
3. **Revision-bound reuse:** cached bytes, parser state, and derived artifacts cannot silently cross a source revision.
4. **Journal before publication:** committed results survive consumer disconnects and can be republished without re-execution.
5. **Effect-owner semantics:** exactly-once claims are limited to operations whose actual effect owner provides a durable idempotency/commit contract.
6. **Consistent checkpoint cuts:** restored cursors, pending operations, journal commits, and DAG frontier agree.
7. **Re-authorize on resume:** a saved grant is historical evidence, not current permission.
8. **Fresh transport:** restored sessions bind new connections; they do not resurrect dead sockets.
9. **Explicit retention:** transient buffers, selected evidence, derived memory, checkpoints, and exports are distinct.
10. **Bounded everything:** reads, requests, memory, journal growth, checkpoint size, replay work, and retention all have budgets.
11. **Observable recovery:** the consumer receives a receipt distinguishing restored, replayed, revalidated, refetched, migrated, and refused state.
12. **No false completeness:** a recovered partial view remains partial unless the required source scope is actually retained or reacquired.

## 9. Construction sequence

### R0 — Journal primitives
Adapt the E-CPU trajectory pattern into a FileVisor append-only journal contract: canonical event frames, sequence continuity, receipt chain, sparse index, verification, replay, checkpoint boundary, and crash-safe append/resume. No runtime side effects are driven by journal replay yet.

### R1 — Observation ledger
Persist observation receipts and optionally selected byte windows as content-addressed artifacts. Add revision validation, quota, explicit retention modes, and proof that no-retention mode writes no source payload to disk.

### R2 — Interpreter session contract
Define an adapter protocol for create/observe/consume/snapshot/restore/close. Snapshot state must declare its schema, interpreter implementation fingerprint, source dependencies, and retained-artifact references.

### R3 — Operation/effect ledger
Give operations stable identities and explicit prepared/committed/published phases. Begin with pure deterministic interpreters. Add idempotency only through a capability supplied by the effect owner.

### R4 — Session checkpoint
Compose journal boundary, operation frontier, observation ledger, interpreter snapshot, source pins, and stream cursors into one verified consistent cut. Add restore refusal tests for stale revisions, changed backends, missing artifacts, altered checkpoints, and unauthorized pending work.

### R5 — Headless I/O runtime
Expose application-facing virtual handles and typed syscalls for describe, read, stream, query, navigate, retain, checkpoint, resume, and export. Keep the first implementation local/loopback and read-only.

### R6 — Recovery and fault matrix
Kill the interpreter/runtime at every operation boundary; restart in a new process; assert no duplicate committed effect, no lost published result, no invalid source reuse, and no unbounded refetch. Test requester-only, receiver-only, and joint restart paths.

### R7 — Consumer adapters
Integrate PDF, Parquet, Safetensors, JSON, text and model interpreters through the session contract. Demonstrate that an application can close and resume a useful logical view without materializing the source.

### R8 — Multi-host lineage and policy
Only after local recovery is sound, add shared session storage, CAS/lease/authority policy, anti-rollback, and distributed recovery using the existing E-CPU lineage substrate. Do not invent a second quorum or distributed transport.

## 10. First falsifiable demonstration

A single remote Parquet source is queried through DuckDB/FileVisor. The application receives a streamed aggregate, then checkpoints the query session and terminates the interpreter process before the result is acknowledged. A fresh process resumes from the checkpoint:

- it verifies the checkpoint and observation receipts;
- it does not re-fetch source ranges already retained and still revision-valid;
- it does not repeat a committed query effect;
- it republishes the result with the same semantic operation identity;
- if the remote ETag changed, it refuses stale reuse and replans/re-observes;
- if no source payload was retained, it explicitly re-fetches the required ranges rather than pretending the bytes survived.

The test records bytes transferred, ranges, interpreter invocations, replay count, retained bytes, result digest, and recovery receipt. This is the first end-to-end proof that FileVisor is a resumable remote-I/O runtime rather than a range downloader.
