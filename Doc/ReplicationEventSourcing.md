# Typed event publishing over replication and EventLog

`BTDB.Replication.EventSourcing` supplies the application execution layer above the provider-neutral replication and
EventLog contracts. It consumes one data topic into one ObjectDB and shares one Layer2 metadata file, an
`IVersionedBlob`, with all publishers and consumers of that data topic. HTTP and Azure are supplied by the existing
adapters; this package does not depend on either.

## Handler API

```csharp
using BTDB.ODBLayer;
using BTDB.Replication.EventSourcing;

public class Increment : EventWithResult<Incremented>
{
    public int Amount { get; set; }
}

public class Incremented
{
    public bool Accepted { get; set; }
    public ulong EventId { get; set; }
}

public class Entry
{
    [PrimaryKey] public ulong Id { get; set; }
    public int Amount { get; set; }
}

public interface IEntries : IRelation<Entry>;

public class IncrementHandler : IEventHandler<Increment, Incremented>
{
    public Incremented? Validate(Increment ev) => ev.Amount <= 0 ? new() { Accepted = false } : null;

    public Incremented Consume(Increment ev)
    {
        Ambient.Relation<IEntries>().Upsert(new() { Id = ev.EventId, Amount = ev.Amount });
        return new() { Accepted = true, EventId = ev.EventId };
    }
}
```

For events without a result derive from `PureEvent`, implement `IEventHandler<TEvent>` with synchronous `void Consume`
(and optional `void Validate`), and register with `EventDispatcher.Register<TEvent>`. For results implement
`IEventHandler<TEvent, TResult>` (where `Validate` defaults to returning `null`) and register with
`Register<TEvent, TResult>`. `BTDB.SourceGenerator` also discovers every concrete public or internal event handler
class (skip any with `[ManualEventHandler]`) and generates an AOT-safe `IServiceProvider` factory so
`EventDispatcher.RegisterGenerated(...)` registers all of them without reflection. Registration is per dispatcher and
frozen when a publisher is constructed, so isolated nodes in the same process do not share a global handler table.
Applications with their own generated dispatchers can implement `IEventDispatcher` instead.

Reference `BTDB.SourceGenerator` at the matching base version and set `AllowUnsafeBlocks` in the application project
for the default BTDB metadata path. The generated `Event` base makes its subclasses eligible for metadata generation;
the generator also supplies relation metadata. Annotate additional nested event payload types with `BTDB.Generate`
when they are not otherwise discovered by the generator.

`WaitForAppliedAsync(eventId)` completes once this node's database made an event visible (`LastAppliedEventId`
reached it), for example one whose ID another node announced. Waiters wake once per visible batch, without polling,
and fail when the publisher stops first.

`CatchUpAsync()` is for a reader that has no event ID to wait for, such as a git client that pushed through one node
and fetches through another. It asks the data topic for the end of what it has accepted (`GetBoundsAsync().Next`,
which covers every receipt completed before the call), waits until this node applied that far, refreshes the caller's
query scope and returns that event ID (0 while the topic is empty). Every publication that returned on any node before
the call is then visible here, so reads that catch up first never see an older state after a newer one, whichever
node serves them. On the topic's owner it costs a check that it still owns the topic: none while it is writing, one
storage read on an idle topic. On another node it costs one request to the owner. Concurrent calls on a node share
both. When the owner does not answer within `EventLogOptions.OwnerTimeout`, the topic's end is read from storage. The
call fails when the publisher stopped, at once when this node stopped consuming (see detachment below), and with
`ObjectDisposedException` after disposal. Disposal also ends a call still waiting for the topic's end. With
`EventPublisherOptions.SoleWriter`, for a publisher that is its data topic's only writer (a single node sets it), the
call asks the topic nothing: it waits for startup replay and returns `LastAppliedEventId`, because every publication
returns only after it was consumed here. `EventPublisherOptions.OnCatchUp` reports how each call ended (duration,
the event ID and how far behind the node was, the error, cancellation) for metrics.

`PublishAsync(PureEvent)` and `PublishAndWaitAsync(EventWithResult<TResult>)` are deliberately non-async entry points:
validation and its exceptions occur synchronously before they return. Returning a non-null result from validation
rejects publication and immediately returns that result; throwing rejects publication with that exception. Neither
case writes data or metadata. A successful publication waits for durable data-topic acceptance and successful local
consumption; it does not await every replica or canonical database publication.

Validation sees the caller's local read-only snapshot. It is not a distributed precondition: other accepted events
can be consumed between validation and this event. Enforce ordered business invariants in `Consume` too. A handler
may return an application rejection without changing data; the event's commit cursor still advances normally.
Validation does not run again during replay. Do not mutate or reuse the event object until publication completes.

An event whose serialized form exceeds `EventPublisherOptions.MaximumEventSize` fails its publication with
`EventTooLargeException` (event type, size and limit) without writing data; metadata for a new event type may already
be written. The default matches the EventLog default `MaxRecordSize` of 51 MiB, which admits 50 MiB payloads; keep
it at most the data topic's `MaxRecordSize`.

## Data topic and metadata file

Use one data topic, for example `application-events`, and one Layer2 metadata file for it: an `IVersionedBlob` that
is read whole and replaced whole under a version condition. In production use `AzureVersionedBlob` on a blob next to
the EventLog, for example `application/application-events.layer2`; for a single local node use
`FileSystemVersionedBlob`, which one process owns. The file is bound to the data topic's name: a file of another topic
fails startup with `InvalidDataException`. All instances use the same type-name mapping and compatible handlers.
`EventPublisherOptions.TypeNameMapper` supports persisted type names and upgrades.

The flow uses `CatalogEventSerializer` and `CatalogEventDeserializer` over the file:

1. At startup, read the file once; a missing file is empty metadata. Nothing follows the file afterwards.
2. Serialize the validated event. When it uses types the file lacks, the serializer proposes the file with all of them
   appended; write it on condition of the version read. Applied: install it and serialize again. Rejected (another
   node wrote first) or Ambiguous (the outcome is unknown): read the file, install it and serialize again. Types are
   found by shape, so the ones another node or this node's own landed write stored are not written again.
3. Append only the resulting Layer2 data bytes to the data topic. Serialize and dispatch local publications in one
   lane, releasing it once the data write is dispatched so independent receipts can be batched by EventLog.
4. A consumer meeting a type the installed file lacks reads the file once (concurrent misses share the read).
   Metadata is durable before any data that uses it, so a type still missing then means damaged data, and the
   publisher stops with `InvalidDataException`.

Proposed metadata is never used before its write applied, and the file only grows: type IDs never change. Existing
event types reuse their stored types, also after a restart; metadata is not repeated per event. The file keeps names
interned and loads without parsing, and a deserializer builds only the types it reads. The format and its
measurements are in [Layer2MetadataFilePlan.md](../BTDB.Replication.EventSourcing/Layer2MetadataFilePlan.md).

Keep the file for as long as the data topic exists, including across database checkpoint restore, and change it only
through publishers: a file that changed other than by appending stops the publisher. Data may be retained from a
later offset only when every supported canonical restore and replay cursor can still reach it. Startup fails if the
database cursor is outside retained data bounds. The data topic is supplied through `IEventTopic`; the EventLog
service owns its durability, transport and ambiguous-write reconciliation.

The serialized data envelope contains the event and a publication correlation GUID. Consumption can finish before
the data append's receipt reaches the publisher; correlation binds that committed result to the original local caller
in either order. It is not a business deduplication key or a replacement for the ordered data offset. Event IDs are
assigned on consumption from that offset, not by a local counter. `NewPublicationId` and the publication `TimeProvider`
are injectable; the publisher serializes `When` once so every consumer sees the same time.

## ObjectDB, batching and restart

Supply an ObjectDB after canonical restore and relation/schema initialization. Its cursor must follow this mapping:

| Value | Meaning |
| --- | --- |
| Data offset `n` | Event ID `n + 1`. |
| ObjectDB `CommitUlong = 0` | No application event consumed. |
| ObjectDB `CommitUlong = k` | Resume reading data at offset `k`. |

This keeps zero available for genesis and avoids committing the first event with an unchanged cursor. The metadata
file never changes the database's application cursor.

Every event uses `StartWritingTransaction(eventId, inBatch: true)`, and commits its state and cursor atomically.
`MaximumBatchSize` bounds each group of buffered events; `FinishTransactionBatchAfterCurrentTransaction` then makes
the native virtual batch visible. Each event retains its own native transaction and rollback in TRL, so nodes can
use different batch sizes without reframing history. Pending result tasks complete after this visibility boundary.
`BufferedEvents` (default 256) and `BufferedBytes` (default 64 MiB of serialized events) bound the data-reader queue;
the byte budget also covers the batch being consumed, and one event always fits however large. The reader reserves
room before it deserializes a record, so deserialization overlaps with consumption of earlier events; deserialized
events never reference the record payload.

`StartAsync` captures the data topic's current durable end, catches up from the restored ObjectDB cursor and returns
only after that history is visible. During catch-up `Ambient.IsReplay` is true. Records at or beyond the captured end
are live and have `IsReplay` false on every instance. Cancellation of the `StartAsync` wait does not dispose the
publisher; dispose it to stop its workers.

After restart, create a new publisher over the restored ObjectDB, the same data topic and the same metadata file. It
reads the file once and consumes only the missing data tail. Canonical checkpoint/TRL may lag recent
local commits: replay regenerates that tail from the durable EventLog. Never take the cursor from an unverified local
cache or a process-local counter.

## Ambient and replication integration

`publisher.StartQuery()` or `Ambient.StartQuery(publisher)` creates an async-flow query scope. `Ambient.Relation<T>`
lazily opens a read-only snapshot; nested query scopes for the same publisher reuse it. `TemporaryCloseTransaction`
releases that snapshot so a later query in the same scope sees newly visible commits. `Ambient.PublishEventAsync`
and `PublishAndWaitEventAsync` forward to that scope's publisher and, once this node consumed the event, release the
scope's snapshot, so later reads in the scope see it. `Ambient.CatchUpAsync` catches up with that scope's publisher
and releases the snapshot the same way; it throws during consumption, where it would wait for the event being
consumed. Different publishers and their databases remain
isolated even in one process.

During consumption the wrapper installs the event's writer, `CurrentEvent`, `EventId`, `When`, `IsQuery = false` and
`IsReplay`. `Ambient.Transaction` is borrowed: never commit or dispose it. `AllocateId` increments ObjectDB user Ulong
slot 2 inside the transaction; reserve that slot for this allocator. `ReserveIdsUpTo(id)` raises it, never lowers
it, so later IDs stay above IDs imported from elsewhere. The context closes at the end of the handler.
Publishing from a consume context is rejected because every replica would otherwise emit the same follow-up event.

Use the serialized event's fields and deterministic database state to calculate writes. `IsReplay` can inform
diagnostics or application-owned external-effect policy, but must not change replicated database writes. Live
consumption occurs on all replicas; false does not identify a unique side-effect owner. Application external effects
still need the application's own ownership/idempotency policy.

## Actions after a batch

During `Consume`, register work with `Ambient.RegisterPostCommit(Action)`:

```csharp
Ambient.Relation<IEntries>().Upsert(new() { Id = ev.EventId, Amount = ev.Amount });
var eventId = ev.EventId;
Ambient.RegisterPostCommit(() =>
{
    // A fresh read-only query scope sees all successful events in this batch.
    var currentRows = Ambient.Relation<IEntries>().Count();
    notifications.Send(eventId, currentRows);
});
```

Actions run synchronously on the consumption worker, in event and registration order, after the complete native
virtual batch is visible and replication progress is updated. They receive a fresh ambient query scope, so no
transaction or snapshot from the handler is reused. Capture event fields needed by the action; `CurrentEvent` is
null in its query scope. The publisher completes local result waits after processing the actions.

Replay registrations are ignored automatically. A rolled-back event discards its registrations; if a later event
in the same batch fails, the successfully committed prefix becomes visible and its actions still run. Registration
from validation or a query is rejected. Action errors do not roll back committed database state: remaining actions
are attempted, local consumption results remain successful, and `Completion` faults to let the host handle recovery.

Actions are process-local and neither persisted nor retried. A crash between commit and execution can lose an action,
and replay intentionally does not recreate it. Live events run actions on every consuming instance; use them for
node-local work or apply the application's external-effect ownership and idempotency policy. They must not block
waiting for another event to be consumed by the same worker. An `Action` is synchronous: do not pass an `async void`
lambda; explicitly schedule and observe asynchronous work in the application when needed.

## Node discovery

Configure an `EventCluster` for each publisher to discover consumers that finished their startup replay:

```csharp
// The node's ReplicationPresence is registered by AddBTDBReplication. Each running instance has its own node ID.
var presence = app.Services.GetRequiredService<ReplicationPresence>();
var cluster = new EventCluster(nodeId, presence);
await using var publisher = new EventPublisher(database, dataTopic, metadataBlob, dispatcher,
    new EventPublisherOptions { Cluster = cluster }, transactionLogCapture);
await publisher.StartAsync(stopping);

var snapshot = publisher.Cluster; // No I/O; updated by replication presence exchanges.
var self = snapshot.SelfNodeId;
var leader = snapshot.LeaderNodeId;
var live = snapshot.LiveNodeIds;
var settling = snapshot.Settling; // The view may be incomplete: new leader or no leader reached recently.
using (publisher.StartQuery())
{
    var sameNode = Ambient.Cluster.SelfNodeId;
}
var refreshed = await cluster.RefreshAsync(stopping); // After this node's next exchange with the leader.
```

Supply the same node ID used in the host's `LeaderCandidate.NodeId`. `publisher.SelfNodeId` returns it without
I/O, and null when no cluster is configured. `LeaderNodeId` is the selected replication
leader (from its leader document on followers), never data topic ownership. It is null before a leader is
selected and can name a leader that is still activating or no longer reachable. The snapshot exposes no lease or peer
credentials. Use replication's own authority APIs for operations requiring leadership; membership is discovery, not
fencing.

Membership is carried by [replication presence](ReplicationHosting.md#node-presence): each instance announces itself
to the selected replication leader, which keeps the view in memory and returns it to every follower. Membership
therefore makes no shared-storage requests, adds no event topic or replicated database writes, and needs no
synchronized clocks: the leader expires a silent node on its own monotonic clock after three
`ReplicationNodeOptions.PresenceInterval`s plus `RequestTimeout` (about 5 seconds by default). Lease fencing makes at
most one leader aggregate the view at a time.

Each instance registers only after its captured startup data end is visible, before `StartAsync` returns; registration
waits up to `EventClusterOptions.RequestTimeout` (10 seconds) for the leader to confirm it and otherwise continues with
a settling view. Restoring or replaying instances remain absent from `LiveNodeIds`, while `SelfNodeId` and the observed
leader are available in replay handlers. Disposal and consumption failure withdraw the instance and wait for the leader
to receive the withdrawal when it is reachable; a crash expires by the presence timeout.

A new leader starts with an empty view and reports `Settling` until every live node had one presence timeout to
announce itself again; a node that has not exchanged with a leader within that timeout also reports `Settling`. Views
are sampled, not atomic cluster censuses or guarantees that another node is currently responsive; under a partition
each side sees only the nodes reaching its leader. A blocked synchronous handler keeps its node announced; discovery
identifies its live-consumption mode rather than measuring per-event responsiveness.

A node announces one presence value, so use one `EventCluster` per node and per publisher session; a second one on the
same node fails startup. A live consumer with the same node ID on another node also fails startup once the view shows
it (a settling view may not show it yet). A delayed withdrawal concerns only its own node, so it never removes a
replacement running elsewhere.

For a replicated DB, pass its `TransactionLogCapture` into the publisher. `Progress` snapshots the completed event ID
and TRL position after each visible batch and can be returned by `IReplicationNodeHost.GetProgress` once the wrapper
is running. Before that, the host reports its verified restored cut. The replication host still owns restore, authority,
genesis, relation initialization, checkpoint maintenance and process restart, as described in
[ReplicationHosting.md](ReplicationHosting.md). Start the input loop after its schemas are ready and keep consuming
while a lagging leader is activating. Do not wait for leader publication before consuming an event.

## Scheduling on the leader

Use the replication host's injected `ReplicationLeadership` service for long-running application scheduling:

```csharp
await leadership.RunWhileLeaderAsync(async leaderCancellation =>
{
    await scheduler.RunAsync(publisher, leaderCancellation);
}, stoppingToken);
```

This is driven by the activated local leader session, independently of `Ambient.Cluster.LeaderNodeId`. It runs once
per session and cancels on fencing, conservative lease expiry, handoff drain or shutdown. The callback executes on
its own worker without inheriting an ambient transaction; open `publisher.StartQuery()` for each query snapshot.
It may await normal event publication/consumption without blocking the publisher's consumption worker. Join the
subscription before disposing the publisher or database. See
[hosting](ReplicationHosting.md#application-work-during-leadership) for cleanup, failure and cancellation semantics.

## Failure and lifetime

A handler failure disposes its writer without committing: the event's writes, ID allocations and post-commit
registrations are discarded, and earlier successful events in the batch stay. `EventPublisherOptions.
IsFatalConsumeException` then decides between two outcomes:

- **Deterministic (the default for most exceptions).** Every node consuming the event gets the same exception, so the
  publisher commits only the cursor for the event and continues. Its local publication fails with the exception (the
  event keeps its `EventId`), `OnConsumeFailed` reports it on every node, and replay reaches the same outcome.
  Prefer returning a rejection result for expected business failures.
- **Fatal (probably not deterministic).** `DefaultIsFatalConsumeException` treats `OutOfMemoryException`,
  `InsufficientExecutionStackException`, `OperationCanceledException`, `IOException`, `TimeoutException`,
  `ObjectDisposedException` and `ThreadInterruptedException` as fatal, also when wrapped as inner or aggregate
  exceptions. The wrapper flushes the successful prefix, faults `Completion`, fails pending local waits and stops its
  input workers. Restart retries the event from the last successful cursor. Hosts must observe `Completion` and
  arrange restart.

A classification must give the same answer on every node for the same event; an exception that depends on the node
(time, memory, I/O) must be fatal, or replicas diverge. Commit and deserialization failures are always fatal.

### Skipping events that never complete

A fatal exception that repeats, or a process crash that no handler can catch (stack overflow, `FailFast`, an
out-of-memory kill), would retry the event forever. Configure `EventPublisherOptions.Poison` to skip it; it needs
BTDB replication and the database's `TransactionLogCapture`:

```csharp
var poison = new EventPoisonOptions(
    services.GetRequiredService<ReplicationApplicationData>(),
    services.GetRequiredService<ReplicationStatus>(), "main", attemptStorage, nodeId) { Attempts = 2 };
new EventPublisherOptions { Poison = poison, OnEventSkipped = (id, reason) => log.Warning(...) };
```

- **Attempt window.** After every start, the publisher records each of the first `MaximumBatchSize` events in
  `attemptStorage` (key `event-attempts/{data topic}/{node}`) before consuming it. An event that already started
  `Attempts` times on this node without completing is skipped instead. A crash inside a batch is always within the
  window, because the cursor restarts at that batch.
- **Progress.** A restart restores canonical (published) history, which can be behind the crash. Once the window is
  consumed, the publisher waits with `ReplicationStatus.WaitForCanonicalAsync` until the window's completed cut is
  canonical: a leader's when it published the window, a follower's when it compared the window with a leader that
  had published it. Each crash-restart cycle therefore restores further until the window reaches the failing event.
- **Decision in leader.json.** The skip is recorded in `applicationData.btdbEventSkips` (an object from event ID to
  reason; other application data is preserved) before the event's cursor commits. Only the active leader can write
  it, so the decision follows the node whose history is canonical. A follower that exhausted its attempts waits,
  retrying every `DecisionRetryInterval`, until a leader recorded the decision or it becomes the leader itself. After
  `DecisionTimeout` (5 minutes) it stops with `TimeoutException`; if the leader consumed the event instead, the
  restart restores canonical history beyond it.
- **Applying decisions.** Every publisher reads the decisions once at start and skips listed events without
  deserializing them; leader.json is not watched while running. A node that reaches the event first crashes the same
  way and sees the decision after restart. A node that consumes an event the leader skipped diverges from canonical
  history, which replication comparison detects and repairs by restore.
- **Pruning.** After the window is canonical, an active leader removes decisions at or below that event ID: every
  restore starts beyond them. A node that read its decisions before the prune at worst crashes on the event once more
  and then restores beyond it.
- **Operator skips.** On the active leader, `EventPublisher.SkipEventAsync(applicationData, eventId, reason)` records
  a manual decision, for example for a deserialization failure; false means the write was rejected (not the leader
  or a concurrent change). Restart the publishers to apply it. Never skip an event that a node already consumed.

A skipped event commits only its cursor. A local publication waiting for it fails with `EventSkippedException`, and
`OnEventSkipped` reports it on every node.

### Detached nodes of an older build

During a rolling upgrade a node of the older build detaches when the newer generation publishes its schema, and then
reads events of types its build does not have. It meets them without detaching when the newer build kept the same
generation. Configure `EventPublisherOptions.Detachment` so it stops consuming gracefully instead of failing at once:

```csharp
new EventPublisherOptions
{
    Detachment = new EventDetachmentOptions(services.GetRequiredService<ReplicationStatus>(), "main")
        { DrainTimeout = TimeSpan.FromSeconds(30) }
};
```

When an event cannot be deserialized, the publisher consumes nothing more and sets `ConsumptionStopped` at once,
whether or not the database is detached. Queries keep reading the local database, which only falls behind, so the host
must send the node no new requests from then on; `BTDB.Replication.Node` answers them 503. Every wait for a local
consume ends with a `TimeoutException` whose inner exception is `EventConsumptionStoppedException`: the pending ones,
`WaitForAppliedAsync`, `CatchUpAsync` (at once, without asking for the topic's end) and later publications, which still
reach the data topic and are consumed by nodes that can read the event, so their outcome is unknown here. Requests
already running may finish. On a database that is detached, or detaches within `DrainTimeout`, `Completion` faults after
another `DrainTimeout` with `EventConsumptionStoppedException`; on one that does not detach, it faults after
`DrainTimeout` with the deserialization error. Restart or replace the node then.

A newer build's type in a field declared as `object` does not fail deserialization: it loads as a dynamic stand-in.
A handler that reads such a field calls `UnreadableEventDataException.ThrowIfUnknownType(value, "...")` in `Consume`.
The publisher then rolls the event back and treats it as unreadable, with the same graceful stop; without `Detachment`
it stops with the exception instead of rejecting only that event. BackendActions does this for
action inputs, results and progress. An older build reads new fields of known types without them, so keep event, action input and
action result classes for at least one generation after the last build that uses them.

Cancellation after publication dispatch can mean the event was stored and may still be consumed; cancellation is
not proof of absence. A new caller retry is a new publication unless the application event contains its own stable
business deduplication key. Pure events and result events follow the same persistence path.

The publisher owns its workers and ambient scopes. It borrows its database, data topic, metadata file and handler
dispatcher. Dispose it before disposing ObjectDB, EventLog or a `FileSystemVersionedBlob`; disposal waits for input workers and propagates a worker fault.
`Completion` remains observable after startup. Observe publication tasks rather than discarding failures.

## Verification

`dotnet test BTDB.Replication.EventSourcing.Test/BTDB.Replication.EventSourcing.Test.csproj -c Release` exercises
synchronous validation, metadata written once and reused, concurrent publishers whose metadata writes race,
rejected and ambiguous metadata writes, a consumer refreshing the file before dependent data, damaged data and a
file of another topic, isolated ambient contexts, native batch visibility, different batch sizes, consumption before
a receipt, restart without new metadata, cold replay, rollback and missing retained input; the randomized test also
injects rejected and ambiguous metadata writes. Lower-level EventLog, replication, HTTP and Azure tests remain in their owning
suites. The wrapper's Azure integration test uses the real EventLog service, the Azure storage adapter and
`AzureVersionedBlob` with an isolated
Azurite process (or the existing fixture's explicitly configured live account). These checks support application
integration; they do not close production-application qualification B3.
The suite also checks post-commit ordering and visibility, automatic replay suppression, rolled-back registrations,
action failure, delayed startup membership, heartbeat renewal and leader changes with injected timers, crash expiry,
duplicate IDs, replacement-session shutdown protection, cluster isolation and membership through Azure storage.
