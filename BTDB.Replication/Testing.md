# BTDB.Replication testing

This file describes how replication is tested, what the important test groups prove and what is not covered yet.
Protocol rules and open proof items live in [Architecture.md](Architecture.md); core BTDB contracts are in
[ReplicationCore.md](../Doc/ReplicationCore.md), and the clock/lease model behind the authority tests is in
[M1Evidence.md](M1Evidence.md). Tests are evidence for the named scenarios; they do not by themselves close any proof
blocker tracked in Architecture.md.

## Running the suites

```sh
dotnet test BTDB.SourceGenerator.Test/BTDB.SourceGenerator.Tests.csproj
dotnet test BTDB.Replication.Test/BTDB.Replication.Test.csproj
dotnet test BTDB.Replication.Http.Test/BTDB.Replication.Http.Test.csproj
dotnet test BTDB.Replication.Azure.Test/BTDB.Replication.Azure.Test.csproj    # needs Azurite
dotnet test BTDB.Replication.Process.Test/BTDB.Replication.Process.Test.csproj  # needs Azurite
dotnet test BTDBTest/BTDBTest.csproj --filter 'FullyQualifiedName~ReplicationPreparationTest|FullyQualifiedName~TransactionLogCaptureTest|FullyQualifiedName~TransactionBatchingTest|FullyQualifiedName~ReplicationCompactorTest|FullyQualifiedName~KeyIndexSnapshotTest'
```

Install Azurite 3.35.0 (`npm install --global azurite@3.35.0`, the version CI installs) so `azurite-blob` is on
`PATH`, or set `BTDB_AZURITE_EXECUTABLE`. The fixtures start their own loopback instance with temporary storage and
development credentials by default. To keep a run local, leave `BTDB_AZURE_BLOB_ENDPOINT` unset; setting it opts
into live Azure tests that use credentials and create/delete test containers (see [Azure adapter](#azure-adapter)).

## Deterministic simulation harness

`BTDB.Replication.Test/Simulation` provides the deterministic primitives used by the in-process tests:

- `DeterministicScheduler` queues every callback explicitly. `RunNext` runs one callback, `AdvanceBy` advances virtual
  monotonic time and runs due callbacks, and `RunUntilIdle` drains runnable work within a step budget. Equal deadlines
  run in insertion order; paused scopes stay pending; stopped scopes cancel their callbacks. `SeededRandom` is a fixed
  SplitMix64, so the same seed gives the same IDs, backoff and schedule (`SchedulerTest`).
- A callback or invariant failure reports the seed and execution trace and, by default, writes it under
  `simulation-failures` beside the test assembly (inside the ignored `artifacts` tree). Re-run the named test with the
  recorded seed and inputs; the trace is diagnostic, not a replayable program.
- `ClusterFixture(seed)` gives each node separate native BTDB databases, in-memory file collections, allocators,
  application input and scheduler scopes, with background compaction disabled. A seeded native TRL header avoids random
  database identities, so same-seed runs also match native file hashes. After every step it compares each node's
  published root with an independent dictionary replay of application inputs, without opening a reader or retaining a
  root (`ClusterIsolationTest`).
- `SimulatedBlobStore` separates dispatch, remote effect and response, so delay, lost responses and timeouts before
  the effect are independent faults; CAS versions are never reused and buffers are copied at the boundary
  (`StorageFaultTest`). `SimulatedLeases` models finite per-object leases (`LeaseServiceTest`), and `SimulatedPeerLink`
  models opaque-byte queues, delay, partitions and connection replacement.
- `HistoryOracle` reconstructs selected authority, append-only history, cursors and reachable ranges from the observed
  storage journal. `HistoryOracleTest` shows it rejects rewritten history, deletion of reachable files and unselected
  publishers, and that selection alone does not fence an already dispatched predecessor write. Its `ModelAuthority` /
  `ModelHistory` inputs are synthetic fixtures, not native TRL or production leader metadata.

The component and coordinator tests below reuse `DeterministicScheduler` with native BTDB databases, in-memory
conditional storage fakes and `InProcessReplicationPeerTransport`. They do not run through `HistoryOracle`.

## Core BTDB support (`BTDBTest`)

- `TransactionLogCaptureTest`: completed positions advance only at complete commit/rollback, capture preserves native
  bytes across rotations, async open initializes capture from existing TRLs, and compaction keeps unacknowledged TRLs.
- `WriterCancellationTest`: cancelling a queued writer does not leak its reservation.
- `ReplicationPreparationTest`: the event cursor follows writer commit/rollback, a legacy even tail rotates to odd TRLs,
  file-ID parity allocation, startup metadata before application writes and rollback actions.
- `TransactionBatchingTest`: virtual batches keep ordinary per-event commits, and readers do not publish a pending batch
  (`ReadersDoNotPublishPendingBatch`).
- `ReplicationCompactorTest` and `KeyIndexSnapshotTest`: replicated compaction creates no local KVI, keeps files needed
  by readers and export snapshots, and cancelling a remote export leaves local compaction running.
- `NativeFileRestoreTest`: restored native file IDs stay physical IDs through KVI and TRL.
- `ObjectDbInitializeRelationsTest`: relation schemas are checked read-only and persisted in at most one startup writer,
  including empty relations, index upgrades and rollback on failure.
- `ObjectDbCompactorLeakCleanupTest`: leak candidates apply identically and idempotently in two databases, including
  rollback, and replicated compaction never erases leaks on its own
  (`ReplicatedCompactorDoesNotIndependentlyEraseDetectedLeaks`).

## Canonical TRL lane necessity and limits

`CanonicalTrlPublisherTest` publishes real native commits and rollbacks through an in-memory conditional store.
It covers ordered multi-file publication, fixed shared names across terms, ambiguous writes, unchanged-content adoption,
authority loss, and byte-for-byte create collision checks (identical objects, identical shorter prefixes and divergence).
`RestartDuringMultiFilePublicationTerminatesTheUnfinishedTransactionWithARollback` interrupts publication at multiple
file boundaries, restores into both memory and disk storage, checks the rollback terminator and restored base, then
executes a transaction that differs from the abandoned one from its first command: activation adopts, publication
succeeds, a follower holding the complete abandoned transaction diverges, and delayed old requests are harmless
(the regenerating open diverged here). `EveryRestoreTerminatesAnUnfinishedTransactionWithTheSameBytes` checks the
terminator is deterministic, and `OldCreateWinningTheTerminatingSuccessorConflictsAndARestoreTerminatesAgain` lets the
old leader's delayed create take the successor ID first. `DivergentCreateCollisionFencesTheLeaderAndRequestsRestart` checks that
an actual create collision stops serving and requests restart rather than merely giving up the lease.

The lane keeps one unresolved conditional intent because an old read cannot prove a delayed request failed.
Exact retries preserve the same token and source cut. Range comparison uses bounded 64 KiB buffers.
`TrlFileNameTest` rejects noncanonical names and term directories. Azure tests verify TRL checksum/deletion metadata, ID discovery
from filenames (including a legacy gap), checkpoint restore after pruning genesis, CAS fencing and persistent deletion
marks. PVL/KVI metadata consists only of SHA-256 and optional deletion deadlines.

## Discovery, restore and local cache

- `CanonicalTrlPublisherTest` restore cases: discovered history resumes publication in a new term; broken selected
  links, a missing published genesis and changed object versions fail instead of restoring wrong or empty state; an
  interrupted restore retries without trusting partial cache.
- `ReplicationFileSetTest`: exact remote IDs, cache reuse only after extension, length and SHA-256 checks, separate
  local/remote inventories, shared and bounded prefetch, collision safety, removal of partial downloads,
  `FailedInitializationPublishesNoPartialInventory`, and
  `RetiredPublicationGetsAFreshIdentityInsteadOfRecreatingItsKey`. Downloads keep four 4 MiB range reads in flight and
  write blocks in order (`DownloadUsesBoundedParallelBlocksAndPreservesOrder`); sealed files with a checksum are
  verified while written (`DownloadVerifiesSealedChecksumBeforeEstablishingPlacement`), and one failed block cancels
  the others (`FailedParallelBlockCancelsOtherReadsAndRemovesPartialFile`). Local write failures also cancel and drain
  pending reads before reporting the original disk error (`FailedLocalWriteCancelsPendingReadsBeforeReportingTheError`).
  Reading 100 verified cached PVL headers makes zero remote reads instead of 100, both after warm initialization and
  completed prefetch (`VerifiedCachedHeadersNeedNoRemoteReads`); eviction or replacement falls back to remote headers.
  `AbandonedStreamingDownloadIsDownloadedAgainAfterEviction` covers prefetch and streaming retries after the original
  reader was abandoned and its downloaded file evicted. `DisposalCancelsAndDrainsAbandonedStreamingChecksum` holds a
  cache read in progress and verifies that disposal waits for it and never exposes cancelled validation.
  `StreamingChecksumIsSharedWithPrefetchAndSurvivesOneCancelledWaiter` checks a single shared checksum, cancellation
  isolation and PVL placement reuse without uploading the verified copy again.
- `AsyncOpenTest`: discovery reads only needed KVI/TRL headers and prefetches KVI references in parallel. A restored
  complete canonical tail continues the leader's native file at its exact committed EOF, while partial, corrupt or
  sealed tails rotate (`RestoredCompleteCanonicalTailContinuesTheLiveLeadersNativeFile`,
  `ReplicatedOpenDoesNotAppendBeyondAnUncleanOrSealedTail`); this defect was found by the process tests.
- `RestartRecoveryTest`: with plain or compressed KVI and empty or corrupt cache, a fresh process state restores a
  checkpoint after obsolete TRLs (including genesis) are deleted, adopts a new term, publishes, and restores again.
  With a version-strict test adapter, replacement checkpoints or tail appends landing after discovery make the stale
  attempt fail, and a repeated initialization/open selects the new state without mixing versions.
  `CanonicalTrlInventory` and the Azure adapter instead continue from newer versions that keep the selected bytes
  (`AppendedTailStillRestoresTheSelectedPrefixAndRediscoveryUsesTheNewHistory`, `AzureQualificationTest`).

## Checkpoints and remote maintenance

`CheckpointPublisherTest` streams native KVI with whole-PVL remote ID substitutions and unchanged TRL. KVI upload
starts only after the canonical TRL cut and required PVLs are published; pending, cancelled or conflicting canonical
state and authority loss stop it before the first KVI chunk. Lost KVI/PVL replies retain their identity, conflicting or
missing SHA fences the session, restored PVLs are reused without upload, and a promoted follower reuploads a missing
restored PVL at a fresh ID.

`RemoteMaintenanceTest` covers delayed deletion that preserves the recovery closure and never reuses the highest ID,
version protection defeating a delayed delete, protection only of new or marked PVLs, failed KVI never authorizing
deletes, restore of an actual compacted checkpoint after cleanup, and the maintenance watchdog deadline.
`CheckpointRequestTest` (Azurite) bounds a steady-state checkpoint to three listings and no request per retained
file. Deletion delay must be positive; these tests use small
positive delays in virtual time.

## Follower comparison

- `TrlAllocationTest` verifies automatic legacy conversion during open, identical header selection from a common
  remote inventory despite different local caches, concurrent create reconciliation and lost-response recovery.
  A stale inventory cannot select a different transition ID after a successor has already been published.
  Header-only restart preserves the cursor and data with memory/disk storage and can activate and publish. Conflicting
  headers and already extended successors are rejected without overwriting. Tests also cover deterministic +2
  continuation, exact-ID collisions, invalid size policies and ID exhaustion.
- `TrlPrefixComparerTest` compares independent native databases byte-for-byte over the leader's local files: matching
  history with different batching, legacy even-to-odd rotation, lag, fixed cuts, unchanged event IDs, sticky
  divergence, bounded reads and cancellation. A shorter sealed leader file is divergence even when its returned bytes
  match; different-length values across rotated native logs request a follower restart rather than retrying forever
  (`DifferentLengthValuesAcrossRotatedLogsRequestRestart`). Only a full match advances the matched cut; the comparer never
  acknowledges capture itself.
- `LeaderTrlReaderTest` and `RetainingLeaderTrlReaderTest`: leader reads stop at the complete cut, inline bytes follow
  lineage across files, retention is bounded, and an inline file switch answers the end-of-file check without a peer
  read (`InlineFileSwitchAnswersEndOfFileAndContinuesIntoTheSuccessor`).
- `FollowerComparisonSessionTest`: explicit per-poll cuts and lag retries, fixed cuts during reads, cancellation on
  close, restart requested once on divergence,
  and a new leader compared from the verified restore cut
  (`NewLeaderCannotConfirmBytesOnlyAcknowledgedByItsPredecessor`).
- `ReplicationPeerPollTest` validates poll answers and inline byte budgets. `TransactionLogCaptureTest` (replication
  project) shows `TransactionLogCapture.NonApplicationCommitted` tracks schema commits live and after replay, which the
  leader announces instead of followers scanning its TRL.

## Authority, selection and activation

- `AuthorityTest` and `LeaseServiceTest`: delayed or ambiguous lease responses and process pauses cannot extend
  authority, and one drain deadline waits out every grant.
- `LeaseSessionControllerTest` and `LeaseMaintenanceTest`: renewal before the deadline, late responses cannot revive a
  session, permanent disqualification, and a failed renewal retries before expiry even with a long retry interval
  (`FailedRenewalRetriesBeforeTheLeaseExpiresEvenWithALongRetryInterval`). Only a closed session releases its lease, once,
  including one granted while the node stopped, and never a lost one.
- `LeaderSelectionTest`: exact JSON reconciliation after a lost reply, preserved application data, the generation
  floor, malformed records, and `SameGenerationComparesDatabaseNamesAsASet`. `ReplicationApplicationDataTest` covers
  conditional `applicationData` writes, reconciliation and follower/fenced read-only access.
- `LeadershipActivationTest`: Blob validation despite peer acknowledgement, divergence never adopting, a lagging
  database adopting none, all databases adopting before any publisher is returned, and append racing adoption. `ReplicationProgressWatchdogTest` checks that
  stale timeouts cannot override progress. `FailedParallelValidationReadCancelsSiblingsAndPreservesTheFailure`
  holds earlier ranges while a later range fails: siblings are cancelled and drained, the original failure is reported,
  and no database is adopted.

## Application leadership work

`ReplicationLeadershipTest` covers follower waiting, late subscription, one invocation per activated session,
normal completion, callback failure isolation, execution-context isolation, cleanup before replacement execution,
caller cancellation, fencing, confirmed renewal and conservative expiry while a provider ignores cancellation.
The held-renewal case motivates an independent deadline check: role reports and renewal completion alone cannot
stop work at the proven deadline. Handoff tests issue a live confirmation grant and prove cancellation at drain
start, including an offer that arrives before application activation; a drained session cannot activate work later.
These cases use an injected monotonic scheduler and explicit task gates, with no clock sleeps.

`ReplicationHostingTest` verifies DI integration and activation gating while term selection is held, callback error
isolation and application cancellation during HTTP shutdown before an uncooperative renewal returns. These tests
support the application's lifecycle integration; they do not qualify external effects or close B3.

## Coordinator simulation

`RandomSchedulesKeepOneAuthorityAndConvergeOnOneHistory` explores seeded whole-node schedules beyond the named cases:
three real coordinators under virtual time, random input pacing, Blob outages, peer partitions, process pauses, slow
Blob writes, node replacement by a cold restore, and per-seed TRL rotation and local compaction. After every step no
two nodes may hold lease authority; after healing, the published history must reach the last input with the
deterministic value of every event and every surviving node must converge and acknowledge its capture. CI runs seeds
1–200; `BTDB_REPLICATION_EXPLORATION_SEEDS=first:count` widens the sweep (5000 seeds pass). Seed 1051 found that a
leader restored from Blob served nothing to followers before its first local commit; its smallest schedule is kept as
`LeaderRestoredFromBlobServesItsRestoredHistoryBeforeAnyLocalCommit`.

`ReplicationNodeCoordinatorTest` runs up to three real BTDB nodes with the actual lease, selection, activation,
publisher, comparison and maintenance components under virtual time. Applications execute transactions directly; the
coordinator never runs handlers.

- Failover: `ThreeNodesRestoreFollowAndFailOverAutomaticallyWithDelayedOldPublication` publishes the optimistic tail
  once and a delayed old-term CAS cannot overwrite it; lagging followers catch up and can take over without restart.
- Isolation of work: renewal is independent of blocked publication and late peer replies cannot acknowledge; slow
  canonical writes and checkpoints do not stall publication; local compaction continues on leaders and followers.
- Comparison traffic: one poll per step, each byte received once under load, and
  `CaughtUpFollowerComparesInlinePollBytesWithoutRangeReads` (with and without small logs) needs no range reads.
- Faults: startup outage prevents election, divergence requests restart while local writes continue, malformed leader
  records request restart, and wrong API keys or stale sessions fail authentication.
- Multi-database publication conflict: `ConflictFencesAndRequestsRestartBeforeAnotherDatabaseFinishes` holds one
  database's publication while another detects divergent canonical bytes. Both database orders and providers that
  honor or ignore cancellation fence authority, stop peer serving and request restart before the held call finishes.
  Cleanup still drains outstanding calls before releasing their native sources; no progress watchdog is required.
- Activation conflict: `DelayedPredecessorGenesisConflictsWithActivationAndRestartsWithoutAWatchdog` lands the old
  genesis between empty-root discovery and the new leader's CAS. The new leader fences and restarts without renewing
  the lease or requiring a watchdog; a fresh node restores the winning initialization cursor and can lead.
- Graceful shutdown: `StoppedLeaderReleasesTheLeaseOnceItsGrantsRanOutOrElseItExpires` (a lost release costs only the
  expiry), `StoppedLeaderReleasesTheLeaseOnlyAfterItsLastWriteEnded` even when storage ignores cancellation, and
  `FollowerAndRestartingLeaderReleaseNoLease`.
- Upgrades and database sets: prepared highest-generation handoff before lease expiry, older generations following but
  never contending, removed databases continuing locally with their TRL released to compaction, and leader-only
  initialization that keeps its captured cursor after a lost reply or is recreated at a newer input end after leader
  loss; `LeaderThatInitializedDatabaseFollowsAfterLosingLeaseWithoutRestart` follows the next leader.
- Schema: `CoalescedSchemaDetachesLaggingFollowerAndNeverPromotesItsLocalWork` detaches a lagging follower before
  comparison, never reattaches it, releases its TRL to compaction and requests restart after 15 minutes without
  leader evidence;
  `FollowerRestoredAfterPublishedSchemaTreatsItAsDuplicate` keeps a follower restored past the schema commit following.
- Watchdogs: publication and checkpoint deadlines fence authority despite healthy renewals and delay fatal restart
  while a healthy follower takes over; idle leaders, activation retries and shutdown do not trigger false recovery.

## HTTP adapter and hosting

`BTDB.Replication.Http.Test` uses real loopback Kestrel listeners. `HttpReplicationPeerTransportTest` covers
per-request authentication of the exact leader identity (including key rotation and replaced sessions), cancellation,
rejection of missing, wrong and rotated-out Bearer keys without reading the body, key rotation during body reads,
missing retained bytes, bounded and oversized requests, immediate overload rejection, redirect rejection, invalid range
responses and native comparison across rotated TRLs over the socket. `ReplicationPeerWireTest` round-trips the wire
codec. `ReplicationHostingTest` runs the coordinator inside an ASP.NET host: start only after Kestrel, restore retry
without contention, cancellation during restore, shutdown fencing an uncooperative renewal, restart-required and fatal
failures stopping the host, readiness metrics and configuration validation. See the
[adapter instructions](../BTDB.Replication.Http/README.md).

## Azure adapter

`BTDB.Replication.Azure.Test` uses Azure.Storage.Blobs against a private Azurite by default, or against live Azure
when `BTDB_AZURE_BLOB_ENDPOINT` names a blob endpoint (for example `https://account.blob.core.windows.net`). Live runs
authenticate with `DefaultAzureCredential`, which needs Storage Blob Data Contributor on the account, and create and
delete one container per test; run them from a VM in the account's region so timings match production. It covers lease acquisition with lost-response
reconciliation, finite lease expiry, prepared lease transfer confirmed by the target's renewal, a released lease that is free at once
and whose handle cannot renew, release or write under the next one, selection requiring
lease plus ETag, atomic canonical append/adoption and version-bound reads, end-to-end acquire/select/adopt/publish/KVI
restore, immutable PVL SHA fencing, and restore after obsolete genesis TRLs are deleted via the checkpoint root.
Block Blob and cleanup specifics: `RepeatedAppendsReuseTheirOwnCommittedBlockList` (no block-list reads between
own appends), `SmallTrlAppendsStageOnlyTheirSuffixAndMergeTrailingBlocksOccasionally`,
`CheckpointClearsDeletionMarksWithoutChangingUnmarkedTrlVersions`,
`DeletionDeadlineSurvivesNewAdapterAndDoesNotMoveOnRetry`, throttling surfacing as retryable `IOException`, and
`EmptyPrefixIsRejectedBecauseCleanupListsTheWholeNamespace`.

`AzureQualificationTest` is the provider qualification; its live results are in
[ObjectStorages.md](ObjectStorages.md). A pipeline policy holds requests after dispatch or delays replies:

- `LocalLeaseDeadlineEndsWhileTheServiceStillHoldsTheLease` polls a competing acquire and prints how long the service
  kept each lease, with and without a delayed acquire reply (B1). `LeaseAuthoritySurvivesContinuousTokenRefresh` (live
  only) renews for three lease periods while the SDK refreshes a short-lived managed-identity token on nearly every
  request.
- `DelayedPredecessorRequestsAreRejectedAfterTakeover`, `StalePureValuesUploadFencesWhicheverSessionLandsSecond` and
  `DelayedPredecessorCleanupCannotDeleteAFileTheSuccessorProtects` deliver a predecessor's in-flight append, renewal,
  leader-record write, PVL commit, delete and mark after a successor took over (B5).
- `RestoreOpensTheDiscoveredStateDespiteLaterPublicationCheckpointAndMarks`,
  `RestoreFromAnInventoryWhoseFilesWereDeletedFailsAndAFreshDiscoverySucceeds` and
  `RestoresCompleteConsistentlyWhileTheLeaderPublishesAndCollects` restore while the leader appends, checkpoints,
  compacts and marks files, and check every value of the opened database.

## Process failover

[`BTDB.Replication.Process.Test`](../BTDB.Replication.Process.Test/README.md) launches independent .NET/Kestrel node
processes that use only the public hosting/provider API with real Azure adapters against Azurite, or against live Azure
with `BTDB_AZURE_BLOB_ENDPOINT` (each node then authenticates with `DefaultAzureCredential`):

- `UnavailableLeaderIsReplacedAndItsUnpublishedTailSurvivesWithoutReexecution` kills or (except on Windows) suspends
  the leader without releasing its lease; after real lease expiry the follower publishes the compared unpublished tail
  without rerunning the handler; a resumed suspended leader follows without a restore, and a cold third process
  restores it and continues comparison.
- `StoppedLeaderIsReplacedWithoutWaitingForItsLeaseToExpire` stops the leader's host; a follower leads within seconds
  (1.2 s on Azurite) and continues without a restore.
- `StalledPublicationTerminatesTheLeaderAndFollowerRecoversItsOptimisticTail`,
  `DivergentFollowerTerminatesItsProcessWithoutPublishingItsLocalOutcome` and
  `CrashedFollowerRestartsFromItsOwnDiskStorage` cover the publication watchdog, divergence exit and restart from
  existing local files after a kill.
- `PreparedHigherGenerationTakesOverWithoutWaitingForLeaseExpiryAndTheOldLeaderFollows`,
  `IsolatedLeaderLosesLeadershipAndFollowsTheNewLeaderAfterHealing`,
  `FollowerCutOffFromItsLeaderNeverTakesOverAndCatchesUpAfterHealing`,
  `NodeKilledDuringRestoreRestoresAgainFromItsPartialLocalFiles` and
  `TakeoverActivatesNoDatabaseUntilEveryDatabaseCaughtUp` cover planned handoff across processes, injected storage and
  peer partitions, a kill after the first TRL block reaches disk while later ranges are blocked, and partial multi-database activation.
- `ObjectDbRollbacksInsideVirtualBatchesReplicateAndSurviveFailover`,
  `UpgradedLeaderPublishesItsSchemaDetachingOldFollowersWhileUpgradedReplacementsRestoreIt` and
  `UpgradedFollowerExecutingBeforeItsSchemaIsPublishedRestartsWithoutAffectingHistory` and
  `RollingSchemaUpgradeUnderInputRestoresTheLaggingUpgradedLeaderOntoPublishedHistory` run a sample ObjectDB application
  (B3): rollbacks inside virtual batches, replay across failover, and the schema upgrade lifecycle with and without
  continuous input.
- `PublicHostingApiTest` guards the external-consumer boundary: no friend-assembly access, no public way to create or
  renew authority, and no secrets in public record strings. See [hosting contracts](../Doc/ReplicationHosting.md).

## Event log

The optional event log (`BTDB.Replication.EventLog`, see [EventLogImplementationPlan.md](EventLogImplementationPlan.md))
has its own suites under `EventLog/` in `BTDB.Replication.Test`, plus Azure and HTTP tests:

- `EventLogFormatTest`:
  - round trips of splits, frames, records, transfer runs and seals;
  - an empty split is valid but never sealed;
  - every flipped byte and every truncation is detected;
  - merged objects are deterministic, copy frames byte for byte and index every record;
  - topic names and object keys are validated.
- `EventLogOwnerLaneTest`, with a fault-injecting in-memory storage:
  - topic creation and contiguous offsets;
  - rotation with proactive seals and no seal-only writes;
  - large records in their own sealed split, including into an empty tail;
  - repeated ambiguous writes, both landed and not landed, never duplicate;
  - candidate takeover fences the owner, and a predecessor winning the race fences the candidate;
  - resubmission to a new owner returns the original offsets;
  - a delayed first dispatch reaching a new owner returns the offset of its committed retry, and a new session at
    the next offset takes over with its first commit without reading;
  - a landed write whose response was lost stays committed even when a takeover follows it;
  - pipelined sequences commit in order, and an unfilled gap fails;
  - idle-owner validation detects a takeover, does not trust a write dispatched before it, and is not fooled by
    cleanup marking its sealed tail;
  - concurrent validations share one tail check on an idle owner (two for calls made while one runs) and read
    nothing on a busy one, and a tail check that never ends is abandoned after `OwnerTimeout`;
  - takeover of a sealed idle tail through a header-only successor, including when a helper created it first;
  - oversized records are rejected.
- `EventLogServiceTest`, with several in-process nodes, an in-process transport with partitions and the real
  scheduler:
  - unique contiguous offsets from all nodes, and call order of pipelined publications;
  - live following without storage requests;
  - takeover of an unreachable owner with exactly-once commits, and the deposed owner forwarding afterwards;
  - an idle deposed owner and its subscribers noticing the takeover through heartbeat validation;
  - a leaving owner taken over at once, with what it accepted committed once and its own readers going on, also when the
    first takeover loses to its last write, and no new subscription or takeover for a peer there;
  - the retry of a record that the old owner did not commit, while the new owner holds later ones for it;
  - fresh bounds from a follower, with a storage fallback;
  - concurrent bounds on a follower share one request to the owner, a call made during a request waits for the next
    one, a caller that cancels leaves the request to the others, and a request to an owner that never answers ends
    after `OwnerTimeout` and reads storage;
  - a deposed owner that the caller still reaches proves its ownership before answering, so the answer covers what
    its successor committed;
  - concurrent answers after a merge pass share one listing of the first offset;
  - takeover of a restarted node's own session;
  - an out-of-range read failing;
  - gap-free storage replay followed by live records.
- `EventLogMergerTest`:
  - level-1 and level-2 objects named by first offset;
  - reads from every offset through the header index;
  - no deletion before the deadline, and cleanup afterwards;
  - appends after cleanup, and the tail and its group are never merged;
  - identical objects from concurrent and repeated mergers;
  - verification and cleanup after a crash between creation and marking;
  - a reader with an old cached listing reads past splits deleted since, instead of stopping;
  - a reader whose listing returned merged objects made after it returned the splits reads on after them;
  - merged objects of many small records stay within `MaxMergedObjectLength`, whose header indexes every record;
  - merging in the owner service.
- `EventLogLateCreateTest`: an owner whose successor create lands on the name of a split that merging deleted is
  fenced, and a reader that walks on to that split does not read it: from a listing kept since before the merge with the
  default deletion delay, and within one read.
- `AzureEventLogStorageTest` (Azurite):
  - the conditional-write, owner, range, listing and deletion contract;
  - staged large content;
  - an owner lane that loses upload responses without duplicates;
  - two nodes over Azure.
- `EventLogHttpTest` (Kestrel):
  - wire round trips and rejection of malformed input;
  - three nodes publishing and following over HTTP;
  - rejection of unauthenticated requests;
  - a stopping host that ends subscriptions and answers the submission it accepted;
  - takeover after the owner process stops.
- Lean proofs in [Proofs/](Proofs/README.md) (`lake build`), over every interleaving of abstract models:
  - the split chain never forks, committed history only grows, sealed splits never change, and a successful write
    lands exactly at its writer's next offset;
  - the session rule before the 2026-10-27 fix could commit one Publish call twice when a first dispatch arrived late
    at a new owner (a counterexample);
  - the implemented rule, which derives an unknown session's state from history, commits each transfer once, keeps
    per-session call order and returns exact receipts;
  - owner validation for bounds trusts only a write or tail check dispatched after the call, also when one check
    answers every call that started before it, so bounds never end below a completed receipt; the rule before the
    2026-10-28 fix did not;
  - background merging keeps every split readable from an existing object under concurrent, stale mergers, and never
    deletes the latest split.

Not covered yet:

- TLS and proxy paths.
- Multi-VM partitions.
- Exhaustive interleavings of seal, create and takeover in the C# code. The listed cases are directed schedules;
  the Lean proofs cover an abstract model, related to the code by inspection.
- Sustained load with merging on live Azure.

## Recorded measurements

[Measurements.md](Measurements.md) owns benchmark results and their hardware/workload limits, including Azure cold
and warm restore, peer traffic, publication and handoff. [ObjectStorages.md](ObjectStorages.md) records provider
qualification; [M1Evidence.md](M1Evidence.md) records clock and lease timing. These are recorded runs, not results of
an ordinary local test invocation.

## Not covered yet

- Production-application qualification (B3), including its input retention, handlers and external effects.
- Live Azure runs in CI and sustained production-load throttling/credential behavior. Injected throttling and
  continuous token-refresh scenarios do exist; see the Azure tests above.
- Physical disk faults: no torn-write, power-loss or full device-failure model. Unit tests inject local write errors;
  subprocess tests kill, suspend or partition processes.
- Exhaustive interleavings: seeded schedules are not model checking, and `HistoryOracle` is not attached to coordinator
  or adapter runs. Held-request tests cover specific publication/deletion races, not every possible schedule.
- Real network partitions and the production TLS/proxy path; process tests inject partitions per node.

Production clock measurements already exist in [M1Evidence.md](M1Evidence.md). In-process tests use virtual time;
public hosting uses `SystemReplicationScheduler`, not an NTP-adjusted Stopwatch clock.
