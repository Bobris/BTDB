# Catching up before a read — implementation plan

Status: planned on 2026-12-20. Decided on 2026-12-20, "Without lease first": phase 1 ships without the owner read
lease. C1 (EventLog), C2 (event sourcing) and C3 (node and HTTP helper) are implemented, and C4's local benchmark
ran (`BTDB.Replication/Measurements.md`, "Catching up before a read"); its AKS run is open. Section 10 records the
decisions.

A node of a `BTDB.Replication.Node` cluster serves reads from its own database. `PublishAndWaitAsync` returns once the
node that published has consumed the event, so a read that reaches another node a moment later can miss it: a CI
pipeline that a git push starts, for example, fetches from whichever node the load balancer picks. This plan adds one
call, `CatchUpAsync`, that a request makes before it reads: it waits until its node has every event the data topic had
accepted when the call started.

## 1. Goal

**The guarantee.** When `CatchUpAsync` returns on node X, having started at time `s`, X's database has made visible
every event that the data topic had accepted before `s`: stored durably by its owner, whichever node published it and
whichever node owned the topic, whether or not the publisher had its receipt yet. A query snapshot opened afterwards
sees them; the call refreshes the caller's ambient query scope for that.

Consequences:

- Every `PublishAsync` and `PublishAndWaitAsync` that returned on any node before `s` is visible on X afterwards. A
  publication returns only after its receipt (`EventPublisher.PublishStoredAsync` awaits the offset, then the local
  consumption).
- Every event that any node had made visible before `s` is visible on X afterwards, because a node consumes only
  durable records. Reads that catch up first are therefore linearizable with respect to the data topic: a client never
  sees an older state after a newer one, whichever nodes serve it.
- Events published concurrently with the call may or may not be included. An event whose consumption failed
  deterministically counts as applied (its cursor commits), and so does a skipped poison event.

**Requirements** (from the request):

- At most one in-cluster round trip per catch-up, nothing on the node that answers it, shared by concurrent catch-ups
  on a node: one that arrives while a request is in flight joins the next request, so its answer is never older than
  its arrival. No timer may delay a catch-up when the cluster is idle. Phase 1 (section 4) meets all of this except
  one storage read on the answering node when the topic is idle; phase 2 (section 6) removes that read.
- Correct against a stale or deposed owner, during failover and the write pause of a leader change, on a detached or
  stopping node, and under cancellation.
- Nothing on a single node.

Non-goals: bounded-staleness reads, reads that do not wait, ordering of external effects, and any change to how
events are published or consumed.

## 2. What exists today

### The newest accepted position exists: `GetBoundsAsync`

No API is named LastAccepted or HighWater, but `IEventTopic.GetBoundsAsync()` returns it: `EventLogBounds.Next` is
the durable next offset, and its contract is that it "covers every receipt completed before the call started". Event
IDs are offsets plus one (`ReplicationEventSourcing.md`), so offsets `0 .. Next - 1` are events `1 .. Next`, and
`Next` is the newest accepted event ID. `EventPublisher.StartAsync` already uses it as the end of its startup replay.

Who answers it:

- **The data topic's owner, not the replication leader.** EventLog ownership is per topic, fenced by the ETag of the
  topic's tail blob, and independent of the replication lease (`EventLogImplementationPlan.md` section 4). The data
  topic stays with the node that took it, the first to publish or follow it while it had no reachable owner, and
  moves only when that node stops or becomes unreachable. Replication leader changes do not move it.
- **On the owner** `EventLogOwnerLane.ValidateAsync` answers only after a proof of ownership that started after the
  call: a successful conditional write dispatched after the call started, or, on an idle topic, a check that the tail
  blob's version is unchanged (a Get Blob Properties request). A write dispatched earlier proves nothing even
  if its response comes later. `Proofs/EventLogProofs/Bounds.lean` proves this (`fixed_bounds_fresh`) and shows the
  failure of the weaker rule (`current_bounds_stale`). It proves more than the contract says: the answer is at least
  the topic's canonical next offset when the call started, so it also covers a stored record whose receipt has not
  reached its publisher yet.
- **On any other node** `GetBoundsAsync` asks the owner it follows (`POST /_btdb/eventlog/v1/bounds`), follows
  `NotOwner` hints up to three times, never takes the topic over, and reads the tail from storage when no owner answers.
  Storage is linearizable, so that fallback is correct too.

Why the owner validates: an owner that another node took over while it was frozen, or partitioned from that node but
not from the caller, still holds its old next offset in memory and does not know it is deposed until its next write
or heartbeat check. Answering from memory would let a catch-up miss events the new owner accepted (section 6).

What `GetBoundsAsync` lacks for this use:

| Gap | Effect |
| --- | --- |
| No sharing | Every call is its own peer request, and on an idle owner its own storage read. A burst of 500 git requests makes 500 peer requests and, on an idle topic, 500 tail checks. |
| `First` on every answer | The owner caches `First` per ownership but drops the cache after every merge pass that marked or deleted objects; the next calls each list storage again. A catch-up does not need `First`. |
| No bound on a hung owner | The HTTP transport has no request timeout, so a call to an owner that accepts the connection and never answers waits for the caller's cancellation. With sharing, that would block every later catch-up on the node. |

### Existing traffic cannot carry it

A catch-up needs an answer computed after it started, so a message that left the owner before then is useless, and
any message the node can trigger is a request anyway.

| Traffic | Why not |
| --- | --- |
| Follower poll of the replication leader (every 100 ms in `BTDB.Replication.Node`) | Goes to the replication leader, which does not know what the data topic accepted. Waiting for the next poll costs up to 100 ms; triggering one early runs a whole comparison step (inline TRL bytes, a confirmation grant) and would tie database replication to the EventLog, which it must stay independent of (`BTDB.Replication/AGENTS.md`). |
| Presence (every 1 s), `ReplicationLeaderChannel`, backend actions exchange (every 3 s) | Also go to the replication leader, and are slower. |
| The EventLog live subscription from the owner | Carries batches and, on an idle topic, a validated heartbeat once per `HeartbeatInterval` (1 s). A heartbeat validated before the catch-up started proves nothing about what was accepted after it. The stream flows only from the owner, so the node cannot ask for a fresh heartbeat without a request. |

So a catch-up on a node that does not own the data topic makes one request to the owner: the existing `bounds`
request, shared.

## 3. Which position, and why

| Position | Known by | Covers every returned publication? |
| --- | --- | --- |
| Records queued at the owner, not yet written | Owner's memory | Yes, but includes records that may never commit, and nobody else can observe them. |
| **Durable next offset of the data topic** (receipts) | Owner, validated; storage tail | **Yes**: a publication returns only after its receipt. |
| Applied by the replication leader | Leader | No: the publishing node may consume an event before the leader does. |
| Canonical (published TRL) | `ReplicationStatus` | No: lags further. |
| Applied by the publishing node | That node | Only for its own publications, and nobody else knows it. |

In the EventLog an accepted record and a committed one are the same thing: the owner issues a receipt only after the
conditional write that stores the record succeeded. The catch-up targets that position, `T = Next`, because it is the
smallest one that covers every returned publication on every node, and it costs no wait for the replication leader,
canonical publication or other nodes. Waiting for `T` locally is `WaitForAppliedAsync(T)`; `T = 0` means an empty
topic.

## 4. Design

### 4.1 Overview

```
CatchUpAsync on node X
  1. single node: no request; refresh the query scope and return (4.5)
  2. T = shared bounds request (4.3), or the owner's own validated answer when X owns the data topic (4.2)
  3. WaitForAppliedAsync(T); refresh the query scope; return T
```

No new wire message, protocol field, persistent state or option is needed in phase 1: the `bounds` request and its
proof exist. The changes make concurrent callers share the work and bound a stuck request. A cluster in a rolling
upgrade works with mixed versions, because an older owner answers `bounds` correctly, only without sharing.

### 4.2 On the owner: one validation for every caller

`ValidateAsync` has two proofs. Both become shared:

- **Writes.** Under publication load the owner writes continuously, and every call that started before a write was
  dispatched is answered when that write succeeds. That is already shared and costs no storage request; a call waits
  for the rest of the write in flight and then the next one, 1–2 writes (one write took 7.9–10.5 ms p50 on AKS with
  GZRS).
- **Tail checks** (idle topic). Today each call reads the tail properties itself. Tail checks get dispatch numbers
  like writes, and one runs at a time per topic: a call answers from the first check dispatched after it started,
  and one that arrives while a check is in flight waits for the next check, which starts when that one ends. The
  heartbeat validation uses the same checks. An idle topic then costs at most one tail check in flight, however many
  callers and followers ask.
- **A bound.** A tail check that takes longer than `OwnerTimeout` (3 s) is cancelled and proves nothing, so the next
  one can start: a stuck storage read must not hold every later validation. Callers are bounded where they wait: a
  local `GetBoundsAsync` gives the owner's answer `OwnerTimeout`, like the attempts of 4.3, and then reads the storage
  tail, which is correct on any node. Before, a validation waited as long as a write in flight retried, which with
  storage down is until storage answers.

`First` is computed once per cache generation: concurrent callers join a listing that started in the current
generation (only the owner's own merge and retention passes move `First`, and they bump the generation).

Local callers on the owner call this directly, without the follower-side request of 4.3.

`Bounds.lean` models shared checks: numbered with writes, dispatched while no write is in flight and read later, a
check that finds the lane's version current is the lane's latest successful proof. `fixed_bounds_fresh` covers
them: such a check answers every call that started before its dispatch at least the canonical next offset at its
start, because the lane then holds the canonical next offset, which never decreases.

### 4.3 On other nodes: one shared request

`EventLogTopic.GetBoundsAsync`, when this node does not own the topic:

- **One request in flight per topic.** A call made when none is in flight starts one at once. A call made while one
  is in flight waits for the next one, which starts when the current one ends and serves every call that arrived in
  between. Answers are never older than the call; a call waits less than two requests.
- **A request is the existing attempt loop**: the owner it follows, `NotOwner` hints, up to three attempts, then the
  storage tail.
- **Each attempt is bounded.** It ends when the topic gives that owner up (the token that already ends submissions in
  flight to it) or after `OwnerTimeout` (3 s). A timed-out attempt is a peer failure, so the request falls back to
  storage and the next request can start. A local attempt on the owner is bounded the same way.
- **Requests run detached from callers**: without their `ExecutionContext` (no ambient query scope leaks into them) and
  without their cancellation; EventLog disposal ends them. A caller that cancels stops waiting; the request goes on
  for the others.

That gives the sharing semantics the request asked for without timers: a request starts as soon as none is running,
and the only timer bounds a stuck attempt. A node then sends at most one `bounds` request per round trip plus owner
validation, about 100 per second with a 10 ms validation, whatever its catch-up rate. Every caller of
`GetBoundsAsync` benefits, including `ReadAsync` and publisher startup, under the same contract.

### 4.4 The local wait and the snapshot

`WaitForAppliedAsync(T)` already wakes all waiters once per visible batch, without polling, and fails when consumption
stops (section 5). Afterwards the call refreshes the caller's ambient query scope (`Ambient.RefreshQueryIfActive`, as
publications do), so a scope that opened its snapshot before the catch-up reads a new one. `[BTDBQuery]` scopes open
their snapshot lazily, so a catch-up before the first read costs no extra snapshot.

When the node already applied `T`, which is the usual case for reads that do not follow a write, the wait completes at
once and the catch-up costs only obtaining `T`.

### 4.5 A single node

A single node (`BTDBNode.IsCluster` false) returns `LastAppliedEventId` at once and only refreshes the query scope. One
process owns the storage through its `.lock` file, every publication on it returns only after it was consumed locally,
and startup replays everything accepted before. So every publication that returned before the call is already
visible. The node tells its publisher so with `EventPublisherOptions.SoleWriter`, so `Ambient.CatchUpAsync`, which
goes to the scope's publisher, and the HTTP helper skip the request too; the publisher still waits for its startup
replay. An `EventPublisher` used without the node, and without that option, does not know it is alone and validates
locally (a file properties read).

### 4.6 Cost

Latency from the measurements in `BTDB.Replication/Measurements.md` (AKS in one region, GZRS storage). Get Blob
Properties latency is not measured yet; the benchmark of section 12 measures it.

| Where the catch-up runs | Data topic | Peer requests | Storage requests | Expected latency to learn `T` |
| --- | --- | --- | --- | --- |
| Single node | any | 0 | 0 | none |
| Topic owner | busy | 0 | 0 | until a write the owner dispatched after the call succeeds: 1–2 writes, 8–20 ms |
| Topic owner | idle | 0 | 1 shared tail check | one storage read |
| Any other node | busy | 1 shared | 0 | round trip (0.1–0.5 ms) + 1–2 owner writes |
| Any other node | idle | 1 shared | 1 shared tail check on the owner | round trip + one storage read |
| Any other node, owner unreachable | any | the failed attempt | tail discovery from storage | `OwnerTimeout` at most for a hung owner, then a few storage reads |
| With the owner read lease (section 6) | any | 1 shared on other nodes, 0 on the owner | 0 | round trip on other nodes, none on the owner |

A call that arrives while a shared request or check is in flight waits up to twice as long. Then comes the local wait,
zero unless the node has not yet consumed something accepted before the call.

Storage reads stay bounded: at most one tail check in flight per topic, none under publication load. Catch-ups
arriving back to back on an idle topic can keep one check running all the time, one read per read latency (100–200
per second if a read takes 5–10 ms); ordinary git traffic is far below that.

## 5. Failures

| Situation | What happens |
| --- | --- |
| The owner was taken over but does not know yet (frozen VM, GC pause, partition from the new owner only) | Its tail check finds another version, or its next write is rejected; the lane stops and answers `NotOwner`. The node follows the hint or the stored tail to the new owner. Never answered from memory. |
| A write of the deposed owner lands late | It does not count: only writes dispatched after the call started prove ownership (`Bounds.lean`). |
| The owner stops cleanly | It ends its peers' subscriptions with `NotOwner` naming itself, and they take the topic over at once. A request in flight is answered by the leaving owner while its lane validates, otherwise gets `NotOwner` and is retried. |
| The owner crashed or hangs | The attempt fails or times out after `OwnerTimeout`; the request reads the tail from storage, which covers every completed receipt. Catch-ups keep working during the takeover. Their local wait can last until the node's reader notices the owner is gone (`OwnerTimeout`) and reads the missing records from storage. |
| Replication leader change, lease expiry, the write pause of a failover | Irrelevant: a catch-up involves neither the replication leader nor any write. Only when the same node also owned the data topic does the row above apply. |
| Storage unreachable | The owner can prove nothing: its tail check fails, and a write in flight retries until storage answers. After `OwnerTimeout` the call reads the storage tail itself, which fails too, so the call fails with the storage error. Catch-ups need storage, as publications do. |
| Detached node (older build during a rolling upgrade) | Fails at once with the `TimeoutException` wrapping `EventConsumptionStoppedException` that `WaitForAppliedAsync` throws, checked before the request. The HTTP helper then serves the node's data and logs a warning (section 7). |
| Node not ready (restoring, replaying, running initializers) | HTTP requests already get 503 from `UseBTDBNode`. The method awaits `Ready` first, like `WaitForAppliedAsync`; inside an `IBTDBNodeInitializer` it runs at once. While activating as leader the publisher runs, and so do catch-ups. |
| Waiting for a poison-event decision | The local wait lasts as long as consumption is held; the caller's cancellation bounds it. |
| Host stopping, node stopped | Works until the publisher stops (the EventLog keeps serving local callers until disposal). Afterwards the call fails like `WaitForAppliedAsync`; a disposed EventLog fails shared requests with `ObjectDisposedException`. |
| Caller cancellation | Ends only that caller's wait; shared requests and checks go on for others. |

## 6. Answering from memory: an owner read lease (phase 2, needs a decision)

The request asks that the answering node spend nothing, an answer from memory. Phase 1 cannot give that: an owner
may answer only after proving it still owns the topic, and an idle owner's proof is a storage read. An owner may skip
it only if no other node can accept a record while it answers, which is a lease. Raft lease reads skip the leadership
confirmation for the same reason.

**Rule.**

- New `EventLogOptions.OwnerReadLease`, zero (off) by default. A lane records the monotonic time at which its latest
  successful proof (a write or a tail check) was dispatched. Until that time plus `OwnerReadLease`, and while the
  service is not leaving, `ValidateAsync` returns the next offset from memory.
- A node that takes over a topic from another owner session installs itself with a content-preserving owner write and
  then waits `P ≥ OwnerReadLease · (1 + ρ) / (1 − ρ) + margin` (ρ the clock drift bound, as for the replication lease)
  before its first write that carries records. The only takeover without the wait is from an owner that said it
  stops, because a leaving owner ends lease answers before it says so. A topic without any owner needs no wait.

**Why it is safe.** Let the old owner A answer at time `a` under a lease whose proof was dispatched at `p ≤ a` and
linearized at `r ≥ p`. Any takeover write `w` is linearized after `r`, or A's proof would have failed. The new owner's
first record is written no earlier than `w + P / (1 + ρ)`, later than `p + OwnerReadLease / (1 − ρ) ≥ a`. So every
receipt A did not count was completed after A answered, and so after the catch-up started.

**What it costs.**

- Unplanned owner loss takes `P` longer (about 1.5–2 s on top of `OwnerTimeout`'s 3 s) and one extra write: the
  takeover can no longer carry the first records, which the storage screening measured as the fastest takeover. A
  clean stop is unchanged.
- An idle owner keeps its lease only if heartbeat checks renew it in time: `OwnerReadLease` must exceed
  `HeartbeatInterval` plus a slow tail check (for example 1.5 s with the 1 s default). When it lapses, answers fall
  back to validation, still correct.
- Safety then rests on the owner's monotonic clock running while the node cannot act. The replication lease makes
  the same assumption, but there a clock that stopped during a VM freeze only wastes requests, because every durable
  effect is conditional at storage. A lease read would return a stale answer instead, which is a silent wrong read.
  `ReplicationHosting.md` already says a hypervisor freeze may stop every guest clock. etcd serves linearizable reads
  with ReadIndex by default for this reason.
- It reverses two rules of `EventLogImplementationPlan.md`: takeover never waits for lease expiry (section 4), and
  bounds never come solely from an owner's memory (section 3); both, and the proofs, need updating.

**Benefit.** On the owner a catch-up costs a few microseconds instead of one storage read or up to two writes; on
other nodes a round trip (0.1–0.5 ms) instead of a round trip plus 5–20 ms. No API changes between the phases.

**Recommendation.** Ship phase 1, measure catch-up latency against git request latency on AKS (section 12), and add
the lease only if catch-up shows up there. A git fetch spends tens of milliseconds and more in `git upload-pack`.

## 7. API

### Event sourcing

```csharp
public interface IEventPublisher
{
    // ...existing members...

    /// <summary>Completes once this node has made visible every event the data topic had accepted when the call
    /// started, refreshes the caller's query scope and returns that event ID (0 while the topic is empty). Every
    /// publication that returned on any node before the call is then visible on this node.</summary>
    ValueTask<ulong> CatchUpAsync(CancellationToken cancellation = default);
}

public static class Ambient
{
    // Catches up with the query scope's publisher; throws during consumption.
    public static ValueTask<ulong> CatchUpAsync(CancellationToken cancellation = default);
}
```

`EventPublisher.CatchUpAsync` is the general case (4.2–4.4). `BTDBNode.CatchUpAsync`, registered as
`IEventPublisher` in DI, adds the `Ready` wait like its other `IEventPublisher` methods (C2) and the single-node
shortcut (C3). `Ambient.CatchUpAsync`, beside `Ambient.PublishEventAsync`, serves handlers that already run in a query
scope. A new interface member breaks custom implementations of `IEventPublisher`; BTDB has two (section 10).

Clients that can carry an event ID need no catch-up: `WaitForAppliedAsync(eventId)` with the ID a write returned
costs no request at all (a session token, as in section 9). `CatchUpAsync` is for clients that cannot, such as git.

### ASP.NET Core

- `.WithBTDBCatchUp(TimeSpan? timeout = null)` on an endpoint or route group: a query scope as with
  `.WithBTDBQuery()`, plus `CatchUpAsync` with `HttpContext.RequestAborted` before the handler runs. The middleware
  catches up once per request; the endpoint filter does it only when the middleware did not.
- `[BTDBQuery(CatchUp = true)]` for MVC controllers and actions, Razor Pages and gRPC services, handled by the
  `UseBTDBNode` middleware.
- The helper waits for the catch-up at most 20 seconds by default (`BTDBNodeHosting.DefaultCatchUpTimeout`; the
  argument of `.WithBTDBCatchUp(...)` and `BTDBQueryAttribute.CatchUpTimeoutSeconds`), on the host's `TimeProvider`.
  When the catch-up fails (the node is detached or stopping, or neither the owner nor storage answered) or takes
  longer, the handler still runs and reads what the node has, and the node logs a warning naming the request path,
  the reason and how long it waited. Such a read may miss recent events; the request is not failed. An aborted
  request ends without running the handler.
- An application that prefers an error to a possibly stale read calls `CatchUpAsync` itself and decides on failure.

### Metrics

On the `BTDB.Replication.Node` meter, with the node's usual tags:

| Instrument | Meaning |
| --- | --- |
| `btdb.node.catch_up.duration` (histogram, s) | Whole catch-ups that succeeded, including the local wait. |
| `btdb.node.catch_up.lag` (histogram, events) | `T` minus `LastAppliedEventId` when `T` arrived: how far behind the node was. Recorded also when the wait later failed or was cancelled. |
| `btdb.node.catch_up.failures` (counter) | Catch-ups that threw or that the helper stopped waiting for, so the request read possibly stale data; cancellation excluded. Tag `reason`: `timeout` or `error`. |

Every catch-up, also `Ambient.CatchUpAsync` that goes to the publisher directly, reaches them through
`EventPublisherOptions.OnCatchUp`, which the node sets. The helper's timeout reaches the publisher as a cancellation,
so the helper counts it itself.

How many `bounds` requests and tail checks were shared is visible in the tests through the transport and storage
request counters; an EventLog meter is out of scope.

## 8. Rejected alternatives

| Alternative | Why not |
| --- | --- |
| Use the replication leader's applied position | The publishing node may apply an event before the leader does (section 3). |
| Carry the position in the follower poll, presence or the leader channel | Wrong node, and either too old or a request anyway (section 2). |
| A sync marker on the live subscription, as ZooKeeper's `sync()` queues one behind pending commits | Needs a request too, adds a live message kind to the wire, and the answer arrives no sooner than a response followed by `WaitForAppliedAsync`. |
| Let the replication leader own the data topic | Saves the round trip only for catch-ups on one node, costs a topic takeover with every leader change, and couples the EventLog to replication authority, which its design avoids. |
| Make writes wait until every live node applied them | Correctness would rest on sampled presence, and the slowest node would slow every write. |
| Share the request in flight (Go's `singleflight`) | A caller that arrives during the request would get an answer older than itself. |
| Gather catch-ups for a fixed time before asking | Adds latency when idle, which the request rules out. |

## 9. Prior art

- **Raft ReadIndex** (Ongaro's thesis, section 6.4). The leader notes its commit index, confirms it is still leader
  with a heartbeat round, and a follower that asks for the index waits until it applied that far. Here the owner's
  validated next offset is the read index, and the conditional storage write or tail check replaces the heartbeat
  round: storage is the quorum.
- **Raft lease reads** (section 6.4.1) skip that round while a lease bounded by clock drift holds: section 6.
- **etcd** batches linearizable reads: reads that arrive while a ReadIndex round is in flight wait for the next round
  (`linearizableReadLoop`). Section 4.3 borrows that exactly. etcd defaults to ReadIndex rather than leases because
  of clock assumptions.
- **ZooKeeper `sync()`** makes a server catch up with the leader before a read: the same purpose, done with a marker
  (section 8).
- **Kafka** read-after-write: fetch the partition's end offset (`ListOffsets`, latest) and consume up to it. That is
  `GetBoundsAsync().Next` followed by `WaitForAppliedAsync`.
- **Session tokens** (Azure Cosmos DB session consistency, MongoDB causally consistent sessions): the client carries
  the position of its last write and a replica waits for it, with no request at all (section 7).

## 10. Decisions

1. **The owner read lease** (section 6): decided on 2026-12-20, in the person's words "Without lease first". Phase 1
   ships without the lease; the lease (phase 2) is added only if the measurements on AKS (section 12) show the
   catch-up in real git request times.
2. **The name and place**: `CatchUpAsync` on `IEventPublisher` (alternatives: `WaitForLatestAsync`, `SyncAsync`),
   accepting that custom `IEventPublisher` implementations must add it. On 2026-12-20 C2 was started with this name
   and place, and the person asked for it on `Ambient` too; it can still be renamed before a release.
3. **When a catch-up fails**: decided on 2026-12-20: `CatchUpAsync` throws; the HTTP helper waits at most 20 seconds
   by default, then serves what the node has and logs a warning (section 7). The position comes from the data topic's
   owner, which is often not the replication leader, and in phase 1 it costs that node one storage read when the topic
   is idle.

## 11. Tests

EventLog (`BTDB.Replication.Test/EventLog`, in-process cluster with the test transport and storage counters):

- `ConcurrentBoundsOnAFollowerShareOneRequest`: 200 concurrent calls on a follower make at most two `bounds` requests,
  and each answer covers every receipt completed before its call.
- `BoundsArrivingDuringARequestJoinTheNextOne`: hold the owner's answer, complete a publication, call again: the new
  call's answer includes it, not the held one's.
- `ConcurrentValidationsOnAnIdleOwnerShareOneTailCheck`, `ValidationsOnABusyOwnerReadNothing` and
  `AStuckTailCheckIsAbandonedAfterTheOwnerTimeout` (owner lane), and `ConcurrentBoundsAfterAMergePassShareOneListing`.
- `ABoundsRequestToAHungOwnerEndsAndFallsBackToStorage`: the owner accepts and never answers; the request ends after
  `OwnerTimeout`, the callers get the storage tail, and later calls are not blocked.
- `ADeposedOwnerReachableByTheCallerNeverAnswersFromMemory`: the transport partitions A from B only; B takes over and
  commits; C, still following A, gets an answer covering B's commit. Uses a cut between two endpoints in
  `InProcessEventLogTransport`.
- `CancellingOneCallerLeavesTheSharedRequestToTheOthers`.
- The chaos and random-fault tests check, for every `GetBoundsAsync`, that the answer covers every receipt completed
  before the call.
- Lean: the shared-check theorem of 4.2.

Event sourcing (`BTDB.Replication.EventSourcing.Test`, `CatchUpTest` and `EventDetachmentTest`): two publishers on
one topic, the second one's consumption held: `CatchUpWaitsForAnEventPublishedElsewhere`,
`CatchUpRefreshesTheQueryScope` (also through `Ambient.CatchUpAsync`), `AmbientCatchUpNeedsAQueryScope`,
`ACatchUpWaitingForTheTopicsEndEndsOnCancellationOrDisposal`, `CatchUpOnADetachedPublisherFailsAtOnce` (no bounds
request) and `CatchUpAfterDisposalFails`.

Event sourcing, C3: `ASoleWriterCatchesUpWithoutAskingTheTopic` and `EveryCatchUpIsReported` (success with its lag,
cancellation, failure; an exception from the report is ignored).

Node (`BTDB.Replication.Node.Test`, `CatchUpTest`, nodes over a shared directory, each on a loopback port):

- `CatchUpSeesAnEventPublishedOnAnotherNode`: three nodes; node C's consumption held by a gated handler; publish on A;
  C's catch-up does not complete before the gate opens and sees the row after it; B reads it at once after
  `Ambient.CatchUpAsync`.
- `ConcurrentCatchUpsShareOneRequestToTheTopicOwner`: 1,000 catch-ups on a follower while the owner holds the first
  `bounds` request (counted by a middleware on each node) make exactly two; 1,000 on the owner make none.
- `CatchUpOnASingleNodeReadsNothing`: the node sets `SoleWriter`, and the catch-up sees its write.
- `CatchUpsGoOnWhileTheTopicOwnerStops`: 50 catch-ups spread over the owner's clean stop all complete and see the
  event published before.
- `TheCatchUpHelperWaitsForAWriteMadeOnAnotherNode`: with the reader's consumption held, `.WithBTDBCatchUp()` and
  `[BTDBQuery(CatchUp = true)]` hold their handlers until it opens; a 300 ms limit serves the node's data, logs a
  warning naming the path and counts `reason=timeout`; an aborted request runs no handler and counts no failure.

Not written: an owner killed without leaving (the EventLog test `ABoundsRequestToAHungOwnerEndsAndFallsBackToStorage`
covers the hung owner), a replication leader change during catch-ups (a catch-up involves neither the leader nor a
write), and the helper on a detached node (it takes the same path as any failure: a warning and the node's data).

## 12. Benchmark

- `DBBenchmark catchup` (done on 2026-12-21, results in `Measurements.md`), beside `eventlog-e2e`: three nodes in one
  process over loopback HTTP, in-memory storage (optionally with a fixed delay per request) or an Azure account. It
  measures at the event log: `GetBoundsAsync` and the wait for the node's reader, without a database. Catch-ups on
  the owner and on another node, alone and with 16 and 256 concurrent callers per node, on an idle topic and under
  100, 1,000 and 5,000 published events per second. Reports p50/p99/p99.9 latency, `bounds` requests per catch-up,
  the owner's storage reads per second, and the publication latency with and without catch-ups. Locally, with 5 ms
  storage requests: one read per catch-up on an idle owner (5.7 ms, 11.4 ms when calls overlap), no read under load
  (10–13 ms on the owner), one request per 8 or 140 catch-ups on another node with 16 or 256 callers, and under 1 ms
  more on publications. Closed-loop callers on another node wait for two requests on a busy topic (24–25 ms), as 4.6
  expects.
- An `EventLogBench` scenario on AKS (GZRS, zones 1–3) with the same matrix on real storage and network, where Get
  Blob Properties latency and the cost of waiting for the next write are measured. Results go to
  `BTDB.Replication/Measurements.md`; they decide section 10.1.

## 13. Milestones

| ID | Scope |
| --- | --- |
| C1 | Done: EventLog shared tail checks, shared `bounds` requests with bounded attempts, `First` per cache generation; the EventLog tests and shared checks in `Bounds.lean`. |
| C2 | Done: `CatchUpAsync` on `IEventPublisher`, `EventPublisher` and `Ambient`, and `BTDBNode`'s `Ready` wait; its tests. |
| C3 | Done: the single-node shortcut (`SoleWriter`), `.WithBTDBCatchUp()`, `[BTDBQuery(CatchUp = true)]`, metrics (`OnCatchUp`); the cluster and HTTP tests. |
| C4 | Local benchmark done (`DBBenchmark catchup`); the `EventLogBench` scenario and its AKS run are open. |
| C5 | Only if decided: the owner read lease, with a deterministic test of a frozen owner and the takeover wait. |

When implementing, update `Doc/ReplicationNode.md` (serving requests), `Doc/ReplicationEventSourcing.md` (waiting for
events), `Doc/ReplicationHosting.md` (event log bounds), `BTDB.Replication/EventLogImplementationPlan.md` section 8 and
`CHANGELOG.md`, and mark this plan's status.
