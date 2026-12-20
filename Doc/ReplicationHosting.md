# Hosting BTDB replication

The NuGet packages expose public application/storage contracts and ASP.NET hosting extensions. Install
`BTDB.Replication.Http` and, for Azure storage, `BTDB.Replication.Azure` at the same version; see
[packages and release preparation](ReplicationPackages.md). No `InternalsVisibleTo` access is needed. The
[subprocess application](../BTDB.Replication.Process.Test/Program.cs) builds and runs using only these public APIs.
Its loopback controls, test clock and simulated application input are test infrastructure, not production defaults.

For typed application events, `BTDB.Replication.EventSourcing` wraps an initialized ObjectDB and separate EventLog
data/metadata topics with synchronous validation, ordered consumption, native batching and restart replay. See
[the integration guide](ReplicationEventSourcing.md); restore, schemas and authority remain host-owned.

`BTDB.Replication.Node` is such a host, ready-made: one database driven by typed events and backend actions, with
storage in local directories or one Azure Blob container, registered by one call. See [the node guide](ReplicationNode.md).
The rest of this guide describes what it composes, for applications that host replication themselves.

## Composition

Register one node per ASP.NET host. The application supplies:

| Service | Responsibility |
| --- | --- |
| `IReplicationNodeHost` | Restore databases, supply fresh candidate identity, report completed application progress, prepare genesis/schema and handle restart, fatal restart, removal and detachment. |
| `IReplicationLeaderStorage` | Confirm exclusive finite lease acquisition/renewal (no grant when ownership is uncertain), transfer it for a prepared handoff, release it when a leader stopped cleanly (optional, `ReleaseAsync`; without it the lease expires), and read/replace the leader document conditionally on lease plus version. |
| `IReplicationScheduler` | Optional: node-local monotonic elapsed time and serialized scheduled callbacks. Defaults to `SystemReplicationScheduler` (see *Clock and lease settings*). |

`AzureLeaderStorage` implements it with a native Blob lease on `leader.json`. Clients are
created and authenticated by the application. Configure SDK retries to zero because replication reconciles conditional
write ambiguity. Keep authority clients separate from data-transfer clients. For example, inside application setup:

```csharp
// application and authorityContainer are supplied by the host.
var leaderStorage = new AzureLeaderStorage(
    authorityContainer.GetBlobClient("cluster/leader.json"),
    TimeSpan.FromSeconds(15),
    """{"format":1,"clusterId":"my-cluster","term":0,"revision":0,"applicationGeneration":0,"databaseNames":[]} """);

builder.Services.AddSingleton<IReplicationNodeHost>(application);
builder.Services.AddSingleton<IReplicationLeaderStorage>(leaderStorage);
builder.Services.AddBTDBReplication(
    new ReplicationNodeOptions("my-cluster", "https://node.example", pollInterval,
        leaseRetryInterval, requestTimeout, confirmationDuration, applicationGeneration),
    maximumClockDriftPpm: 1000, safetyMargin: TimeSpan.FromMilliseconds(250));

var app = builder.Build();
app.MapBTDBReplication();
await app.RunAsync();
```

Intervals, drift and safety margin are host choices requiring deployment qualification.

### Clock and lease settings

`SystemReplicationScheduler` measures lease deadlines with a clock that time synchronization never adjusts and that
keeps running while the process is stopped: `CLOCK_MONOTONIC_RAW` on Linux and macOS, interrupt time
(`Environment.TickCount64`, 10–16 ms resolution) on Windows. Linux `CLOCK_MONOTONIC` and `CLOCK_BOOTTIME`, which
`Stopwatch` uses, are slewed by NTP (chrony by up to 8.3 % while it corrects an offset), so a custom scheduler must not
use them. Qualified on Azure E-series VMs (see [M1Evidence.md](../BTDB.Replication/M1Evidence.md)):

- `maximumClockDriftPpm: 1000` covers the hardware counter against the service clock with a large reserve.
- `safetyMargin` of at least 250 ms: a 15 s Azure lease was observed free as early as 14.997 s after its acquire was
  dispatched and at most 15.06 s after it, and the Windows clock resolution must fit in the margin as well.
- Do not run a node on a host that suspends (laptops, hibernating VMs): the raw clock stops during system suspend. A
  hypervisor freeze of the whole VM may stop every guest clock. Neither can corrupt published history, because every
  durable effect is conditional at the service; a frozen former leader only wastes requests until it fences. The HTTP endpoint must be an HTTP or HTTPS origin without a path; plain HTTP
sends the API key unencrypted, so use it only on a network the host trusts. The adapter maps `POST /_btdb/replication`. TLS certificates, routing and external authentication to Blob
storage belong to the host. Do not log Authorization headers or raw leader JSON.

The Bearer API key is authenticated against the active leader before reading or decoding the request body. The full
term/session identity is checked after decoding and again after awaited operations, including key rotation or fencing.

Each follower step sends the leader one poll: the progress, published cut and latest schema-commit position of every
compared database and of every new database the leader selects, plus a single confirmation grant. For each compared
database the follower also sends the position its comparison resumes from, and the leader returns its complete TRL
bytes from there inline (up to 4 MiB per poll), so a caught-up follower needs no separate range reads, even across TRL
rotations. The same request, with no databases, is the authority heartbeat of a schema-detached node.

Peer messages use a compact versioned binary encoding (`application/octet-stream`), not JSON. Requests are limited to
16 KiB; a poll response may add the requested inline budget. Inline chunk bytes are sliced from the response without
copying.

Optional `DetachedLeaderTimeout` (default 15 minutes) is how long a schema-detached node may go without leader
evidence before it requests a restart.

`RequestTimeout` bounds each leader discovery and follower control/comparison step. Leader activation, TRL
publication and checkpoint maintenance transfer bulk data and are not cut off by it; lease loss cancels them, and
`ProgressTimeouts` bounds stalled work. Checkpoint maintenance runs beside publication, so a long PVL/KVI upload
never holds back canonical TRL publication. Azure adapters report throttling and other transient provider failures
as retryable `IOException`s.

A node can win the lease while its local execution is still behind already published history. Activation then
keeps the lease and waits: the host must continue executing ordered inputs while the role is `Activating`, and each
retry validates only newly completed local bytes. Only mismatching bytes or an incompatible local continuation require
a restart and canonical restore. Enable the activation progress deadline to bound a candidate that stops catching up.
A winner that took the lease from an older application generation, or whose host reports `AwaitingSchemaFrom`, does not
wait: it restarts at once and restores the published history (see
[Upgrades](#upgrades-schema-detachment-and-leak-events)).

## Local development on one node

The core package also contains local-directory counterparts of the three Azure adapters, for developing and testing an
application on one machine without Azure or Azurite. They implement the same contracts with the same conditional
semantics, so the application runs the unchanged hosting, coordinator, restore and EventLog code; moving to Azure
replaces only the storage registrations (the fourth only with EventSourcing):

| Port | Production | Local development |
| --- | --- | --- |
| `IReplicationLeaderStorage` | `AzureLeaderStorage(blob, duration, initialJson)` | `FileSystemLeaderStorage(directory, duration, initialJson)` |
| `IReplicationStorage` (one per database) | `AzureReplicationStorage(container, prefix)` | `FileSystemReplicationStorage(directory)` |
| `IEventLogStorage` | `AzureEventLogStorage(container, prefix)` | `FileSystemEventLogStorage(directory)` |
| `IVersionedBlob` (EventSourcing metadata, one per data topic) | `AzureVersionedBlob(blobClient)` | `FileSystemVersionedBlob(path)` |

A single node has no peers to reach, so it also needs no peer endpoint. Register it with `AddBTDBReplicationSingleNode`
and `AddBTDBEventLogSingleNode` instead of `AddBTDBReplication` and `AddBTDBEventLog`. They register the same services
(`ReplicationStatus`, `ReplicationLeadership`, `ReplicationLeaderChannel`, `ReplicationPresence`,
`ReplicationApplicationData`, health check, metrics, `IEventLog`) with a transport that connects to nobody, so they run
in any generic host (a console tool, an integration test) without Kestrel, a port or the `Map…` calls:

```csharp
// Shared "object storage" directories; the node-local cache stays a separate OnDiskReplicationFileStorage directory.
// Factories, not instances: the container disposes only what it created (see "Disposal" below).
var shared = Path.Combine(dataRoot, "shared");
builder.Services.AddSingleton<IReplicationLeaderStorage>(_ => new FileSystemLeaderStorage(
    Path.Combine(shared, "leader"), TimeSpan.FromSeconds(15),
    """{"format":1,"clusterId":"my-cluster","term":0,"revision":0,"applicationGeneration":0,"databaseNames":[]} """));
builder.Services.AddSingleton<IEventLogStorage>(_ => new FileSystemEventLogStorage(Path.Combine(shared, "eventlog")));
var mainStorage = new FileSystemReplicationStorage(Path.Combine(shared, "db", "main")); // used by RestoreAsync;
                                                                                         // the host disposes it
builder.Services.AddBTDBReplicationSingleNode(new ReplicationNodeOptions("my-cluster", "single-node", pollInterval,
    leaseRetryInterval, requestTimeout, confirmationDuration, applicationGeneration), 1000, TimeSpan.FromMilliseconds(250));
builder.Services.AddBTDBEventLogSingleNode();
```

Type the host's database storage as `IBindableReplicationStorage`, which both `AzureReplicationStorage` and
`FileSystemReplicationStorage` implement, so `RestoreAsync` and `CreateMaintenance` call `Bind` without naming the
provider. Moving to a cluster then replaces the three storages and the two registrations, and adds the two `Map…`
calls. To exercise the production HTTP registration locally instead, keep `AddBTDBReplication` and `AddBTDBEventLog`
with the file-system storages and a loopback endpoint; keep that endpoint fixed across restarts, so the restarted node
takes over its previous session's EventLog topics at once instead of after `OwnerTimeout`. The single-node event log
uses a fixed identity for the same reason.

- **Single node only.** Other nodes can neither reach a single-node registration nor be reached by it. Use it only with
  storage that one process owns, such as the file-system storages: on shared Azure storage it could lead while other
  nodes cannot follow it.
- **One node.** One process owns each directory through an exclusive `.lock` file while any instance on it is
  undisposed; another process fails with `IOException`. The lease therefore lives in memory: a restarted process
  acquires it at once, while within a process an unrenewed lease expires after its duration as in Azure.
- **Layout.** Each object is a metadata file under `meta/{key}` naming a content file in `data/`; replacing the
  metadata file changes the object atomically, and TRL appends extend the content file in place. Every write is
  flushed to disk. Opening a directory removes crash leftovers (`tmp/` and unreferenced content files). Use one
  directory per database, as each Azure database needs its own prefix, and treat the content as opaque.
- **Faster without disk flushes.** Every write is flushed to disk by default, so one EventLog commit costs two disk
  flushes (about 11 ms on macOS, where .NET uses `F_FULLFSYNC`). For development and tests pass `flushToDisk: false` to
  `FileSystemLeaderStorage`, `FileSystemReplicationStorage`, `FileSystemEventLogStorage` and the node-local
  `OnDiskReplicationFileStorage`: writes still reach the operating system, so they survive a crash of the process,
  but not of the machine, where published records could be lost.
- **Not a backup format.** The directories mirror the canonical history but use their own layout; copy history
  between providers by running a node, not by copying files.
- **Disposal.** Dispose the storages after the host stopped and the application disposed its databases. A host
  restarted in the same process (an integration test) otherwise shares the old instances' lock, and the lease of a host
  that did not stop cleanly: its first acquisition then waits until that lease expires. Register the storages with factories
  (`AddSingleton<T>(_ => new …)`), because a DI container never disposes an instance passed to
  `AddSingleton(instance)`. Mind the order: the container disposes singletons in reverse creation order, so an
  application that resolves `IEventLog` lazily is created before the EventLog storage and would be disposed after it.
  Stop such an application when the host stops (for example as a hosted service registered after
  `AddBTDBEventLogSingleNode`, which stops first), not only in its `Dispose`.

## Restore and application ownership

`RestoreAsync` must restore every required published database before returning `ActivationDatabase` entries. Call
`ReplicationFileSet.RestoreAsync(localFiles, storage, genesis, cancellation)` and open the database over the returned
collection with `BTreeKeyValueDB.OpenAsync`. It discovers the shared native TRL objects with
`CanonicalTrlInventory.DiscoverAsync`, binds them with the complete native PVL/KVI inventory through
`IBindableReplicationStorage.Bind(inventory)` and initializes the collection. When nothing is published yet (a new
cluster or an added database) it starts an empty database instead: `HasPublishedHistory` is false, every cached file
is discarded because unpublished local work is never canonical input, and leader genesis initializes and publishes
the database. The same collection then serves `CreateMaintenance`, so a new database publishes checkpoints from its
first session. Pass `files.HasPublishedHistory ? db.ReplicationRestoredPosition : default` as the restored base.
Writable legacy open conditionally publishes a header-only successor before returning; all nodes derive its ID from
that common remote inventory. It needs no opt-in flag or leader lease. Use writable `IReplicationStorage` as the remote
adapter for automatic conversion. An extended successor causes a restore retry; conflicting headers request restart.
For Azure, use one data adapter per database:

```csharp
var storage = new AzureReplicationStorage(dataContainer, databasePrefix); // or FileSystemReplicationStorage
var genesis = new TrlSuccessor("1.trl", 1);
// Restore and create-only legacy bootstrap need no leadership authority.
var files = await ReplicationFileSet.RestoreAsync(localFiles, storage, genesis, cancellation);
var db = await BTreeKeyValueDB.OpenAsync(new KeyValueDBOptions { FileCollection = files, TransactionLogCapture = capture /* … */ },
    cancellation);
var restoredBase = files.HasPublishedHistory ? db.ReplicationRestoredPosition : default;
// During CreateMaintenance, bind a fresh inventory with the supplied session authority:
// IReplicationStorage maintenanceStorage = storage.Bind(await CanonicalTrlInventory.DiscoverAsync(storage, genesis), authority);
```

The leader may keep publishing, checkpointing and marking files during a restore: the attempt keeps reading its
selected bytes from newer versions that provably contain them and ignores checkpoints published after discovery. It
fails with retryable `IOException` only when a selected file was deleted, so keep the deletion delay well above the
longest restore.

`IReplicationStorage` combines TRL, immutable-file publication and maintenance operations. `IRemoteFileCollection`
remains the read-only inventory contract accepted by `ReplicationFileSet`. A binding preserves its selected TRL
versions and optional authority; create a new binding after acquisition rather than modifying the old one.

The supplied `TransactionLogCapture` belongs to that opened database. `RestoredBase` is the fixed verified startup
file/offset (`BTreeKeyValueDB.ReplicationRestoredPosition`); it is not the follower's moving comparison acknowledgement.
After an unfinished Blob transaction it is the published end of the last TRL, before the local rollback terminator. Return `{id}.trl` for every term. A zero restored base denotes an unpublished addition, never a missing
published file. Failed restore attempts must release their resources before retry.

`ReplicationFileSet` keeps local operations local. Initialize the remote inventory explicitly; local counts, lookup
and enumeration never mean remote inventory. Production nodes use `OnDiskReplicationFileStorage(directory)`: one
`{id:D8}.{hint}` file per ID in a node-private directory, surviving process restarts. Files being appended keep up to
64 MiB of their newest bytes in memory (plus the current 1 MiB block), and readers never lock. After a crash, a file
may lack its last unflushed block; restore validates cached files against the selected remote inventory and discards
the rest, so reuse the same directory on restart. `InMemoryReplicationFileStorage` is intended for tests. Both implement
`IReplicationFileStorage`.
The application owns the database and backing storage and disposes them only after coordination has stopped.

The application owns the ordered event stream and handler execution. All nodes apply the same inputs in the same
order using `StartWritingTransaction(eventId)`. Local commits never wait for peers or Blob. Publish an atomic
`LeaderTrlProgress` through `GetProgress` only after complete local work and before starting the next application
transaction. After a restore, report the restored cut (its `CommitUlong` and
`BTreeKeyValueDB.ReplicationRestoredPosition`) until the first local transaction: a leader that reports no progress
gives its followers nothing to compare, so they cannot advance or release their local history. This is a completed native cut, not a durability acknowledgement or proof of reader visibility during
virtual batching. `ReportStatus` reports the node role, not a comprehensive readiness/lag signal.

### Node presence

`AddBTDBReplication` also registers a singleton `ReplicationPresence`. Each node may announce one short value
(`Announce`, up to 4096 characters, `null` withdraws it). Followers send it to the selected leader once per
`ReplicationNodeOptions.PresenceInterval` (default 1 s), and promptly after a change, as a separate peer request next to
their poll. The leader answers with its view of every announced node, keyed by endpoint, and keeps that view only in
memory: presence makes no shared-storage requests, and expiry uses the leader's monotonic clock, so node clocks need
not agree. A node that stops announcing disappears after three intervals plus `RequestTimeout`.

```csharp
var presence = app.Services.GetRequiredService<ReplicationPresence>();
presence.Announce("{\"role\":\"worker\"}");
var view = presence.Current;                       // no I/O: LeaderNodeId, Settling, Members
var fresh = await presence.RefreshAsync(stopping); // after an exchange that carries every earlier announcement
```

Lease fencing makes at most one leader serve presence. A new leader session starts empty and reports `Settling` until
every live node had one presence timeout to announce itself; a node that has not exchanged with a leader within that
timeout also reports `Settling`. A presence failure, including a leader running an older version without presence
during a rolling upgrade, only leaves the view settling; it never disturbs replication. Presence is sampled discovery,
not fencing: under a partition each side sees only the nodes reaching its leader.

### Requests to the leader

`AddBTDBReplication` also registers a singleton `ReplicationLeaderChannel`. It carries opaque request/response bytes
from any node to the active leader over the follower's existing authenticated peer session, for application
coordination that must reach exactly one node, such as worker heartbeats to a leader-run scheduler. Every node
registers the same named handlers; only the leader's run:

```csharp
var channel = app.Services.GetRequiredService<ReplicationLeaderChannel>();
using var serving = channel.Serve("jobs", async (request, cancellation) =>
{
    return await scheduler.HandleAsync(request, cancellation); // runs only on the active leader
});
ReadOnlyMemory<byte> reply = await channel.SendAsync("jobs", payload, stopping);
```

A handler runs only while this node's leader session is active, the same session that runs
[`RunWhileLeaderAsync`](#application-work-during-leadership) callbacks, so never while activating, draining for a
handoff, after fencing or after shutdown. Its token is cancelled when that session ends or the caller disconnects,
and a result produced after the session ended is discarded. On the leader `SendAsync` calls its own handler directly,
without the caller's ambient context; on a follower it uses the connected leader. It throws `IOException` when no
leader is connected, the leader has no handler for the channel, its session ended or the handler failed. In each case
the request may already have taken effect, so retries must be safe; there is no retry, ordering or persistence.
Requests and responses are limited to `ReplicationLeaderChannel.MaximumMessageBytes` (1 MiB); a request may be held
open, for example as a long poll, and it uses one of the peer endpoint's concurrent requests while it is. A leader of
an older version without the channel fails only these requests. Like presence, the channel is not fencing for external
effects: carry the application's own session or epoch in payloads when a stale leader's answer matters.

### Application work during leadership

`AddBTDBReplication` registers a singleton `ReplicationLeadership` for this node. Inject it into a scheduler or
resolve it from the host's services, then observe its long-lived subscription task:

```csharp
var leadership = app.Services.GetRequiredService<ReplicationLeadership>();
await leadership.RunWhileLeaderAsync(async leaderCancellation =>
{
    await scheduler.RunAsync(leaderCancellation);
}, stoppingToken);
```

`ReplicationLeadership.ApplicationGeneration` is the node's `ReplicationNodeOptions.ApplicationGeneration` once the
node started (null before), so application services that need the generation, such as backend actions, read it
instead of configuring it a second time.

The helper waits as a follower and starts the callback after actual local activation: term selection, canonical
validation/adoption and required schema preparation/publication have completed. A lease acquisition, sampled role
or discovery `LeaderNodeId` alone does not start it. Subscribing after activation starts immediately under the current
session. Repeated role reports and lease renewals do not restart a callback that completed normally; the subscription
waits for the next session instead.

The callback's token is canceled on fencing, conservative lease expiry, handoff drain start or node shutdown. An
independent deadline callback checks the currently proven lease deadline and respects confirmed renewal, so a hung
provider or publication call cannot defer this cancellation. Handoff cancels application scheduling before waiting
out confirmation grants. User callbacks and cancellation registrations do not execute on the coordinator's calling
stack or under its lease locks.

Callbacks for one subscription never overlap: after cancellation, the next active session waits for the previous
callback's cleanup. A session that ended while cleanup was running is not replayed later. Callback exceptions fault
the returned task and end only that subscription; replication remains running. The application chooses its own
retry/restart policy. Caller cancellation unsubscribes, cancels the current callback and waits for its cleanup.
Node shutdown completes the subscription after cleanup. Observe and join this task before disposing resources used
by the callback; replication does not wait for application callback cleanup.

Cancellation is cooperative and does not fence an already dispatched external effect. The scheduler must honor the
token, and external systems still need the application's idempotency or fencing policy. The callback has no borrowed
ambient context; with `BTDB.Replication.EventSourcing`, open `publisher.StartQuery()` where a local snapshot is needed.

### Host identity and schema callbacks

`CreateCandidate` must return fresh session and API-key values for each acquisition, with the configured cluster,
endpoint, generation and complete selected database set. `CaptureInitializationCursorAsync` supplies the predecessor
cursor for a genuinely new database; keep application input for that database stopped until it is initialized.
`PrepareSchemaAsync` uses ordinary ObjectDB startup initialization, must be idempotent across interrupted attempts,
rechecks the supplied authority before writes/commit and updates `GetProgress` with the completed cut, including
genesis or schema-only work. The coordinator publishes genesis/schema before serving as leader.

To change the database structure in a major way, pass the node's `ApplicationGeneration` and an upgrade method to
`ObjectDB.InitializeRelations` there. The upgrade runs in the same schema writer and becomes part of the published
schema commit. Only a leader can publish it, so a node of the new generation asks for the lease by itself. Followers of
the new generation call `TryInitializeRelationsWithoutWriting(relationTypes, generation)` and keep their event loop
stopped until it returns true:

```csharp
public async ValueTask PrepareSchemaAsync(ActivationDatabase database, LeaseAuthority authority, CancellationToken ct)
{
    if (!authority.IsValid) throw new IOException("Leader authority ended before schema preparation.");
    await objects.InitializeRelations(relationTypes, options.ApplicationGeneration, (tr, fromGeneration) =>
        Upgrades.Run(tr, fromGeneration)); // moves the data of fromGeneration to fromGeneration + 1
}
```

The new leader serves only after the upgrade is committed and published, so its input waits for the upgrade; nodes of
the older generation detach on that commit and keep serving the old structure locally until they are replaced (see
[Upgrades, schema detachment and leak events](#upgrades-schema-detachment-and-leak-events)).

### Application-owned event execution

A minimal event loop, run identically on every node; `input` is the application's own ordered stream (an event store,
a Kafka partition), and `progress` holds the latest `LeaderTrlProgress` that `GetProgress` returns:

```csharp
using (var read = db.StartReadOnlyTransaction())
    input.Seek(read.GetCommitUlong() + 1); // Resume after the restored or last applied event.
await foreach (var e in input.ReadAsync(cancellation))
{
    using (var tr = await db.StartWritingTransaction(e.Id))
    {
        Apply(tr, e); // Deterministic: every node must write the same bytes for the same event.
        tr.Commit();
    }
    using var read = db.StartReadOnlyTransaction();
    var cut = capture.Completed; // Complete local work, before the next transaction starts.
    progress = new LeaderTrlProgress(read.GetCommitUlong(), cut.FileId, cut.Offset);
}
```

Keep the loop running in every role, including `Activating`: a lease winner adopts published history only after its
own execution reached it. External effects (messages, payments) are not coordinated by replication; drive them from
application state idempotently, for example through an outbox that only the current leader drains.

### Input retention and restarts

- **Retain input** from the event after the oldest published `CommitUlong` any node may restore until that node has
  caught up. A restoring node resumes after the published history and re-executes everything after it: the former
  leader's unpublished tail plus everything that arrived during restore. Size retention above the worst publication lag
  plus the longest restore and restart, and alert on publication lag well before it approaches retention.
- **Restart on request.** `RequestRestart` and `RequestFatalRestart` expect the supervisor
  (for example the Kubernetes restart policy) to start a fresh process; the host stops its HTTP endpoint first. The
  new process restores every required database before it contends for the lease.
- **Keep the node-local directory** across restarts (a `hostPath` or persistent volume, not the container's temporary
  directory), so a restart validates cached files instead of downloading them; a lost directory only makes the next
  restore cold.
- **Keep the deletion delay** (at least a day) far above the longest restore, and the TRL retention of the input
  source above it too.

### Recommended settings

Values qualified by the subprocess tests on live Azure; measure restore and export times for the real database size.

| Setting | Value | Why |
| --- | --- | --- |
| Lease duration (`AzureLeaderStorage`) | 15 s | Azure minimum; takeover after a crash takes one lease plus activation. A leader that stops cleanly releases it. |
| `maximumClockDriftPpm`, `safetyMargin` | 1000 ppm, 250 ms | See *Clock and lease settings*. |
| `PollInterval` | 50–200 ms | Comparison latency against one small request per follower per interval. |
| `PresenceInterval` | 1 s (default) | One small presence request per follower per interval; changes travel with the next poll step. |
| `LeaseRetryInterval` | 250 ms | Acquisition retries only; renewals schedule themselves within the lease. |
| `RequestTimeout` | 2 s | Must be below half of the usable lease (validated when the first lease is acquired). |
| `ConfirmationDuration` | 1 s | Planned handoff and the stop of a leader wait this long; must be below half of the usable lease (validated). |
| `CheckpointPolicy` (`ReplicationMaintenance`) | defaults: 5 min – 1 day, 64 MiB, ratio 1 | A checkpoint uploads the whole KVI, so it waits until the log appended since the last one is worth it: at least 64 MiB and the previous KVI's length, or a rotated TRL, or a day. Restore then replays about one KVI's worth of log at most. A checkpoint of 100 GiB uploads at 330–450 MiB/s, so its KVI (20–30 % of the data) takes 1–2 minutes. |
| Deletion delay | 1 day or more | Above the longest restore; late predecessor marks can never become due. |
| `ProgressTimeouts` | activation 15 min, publication 2 min, `RestartDelay` 90 s | A cold 100 GiB restore takes 4.4–9 minutes on E8 VMs; restart replication work that stops moving. |

A lease-dependent setting the lease cannot support (a margin consuming the whole lease, a `RequestTimeout` or
`ConfirmationDuration` of half the usable lease or more) stops lease maintenance with `InvalidOperationException` when
the first lease is acquired, instead of silently never holding authority or never issuing grants.

## Upgrades, schema detachment and leak events

A node of a higher application generation than its leader's asks for the lease by itself: it offers a handoff as soon
as it follows that leader, unless a schema detached it for another reason (below). Only a leader can publish the new
generation's schema and run its `InitializeRelations` upgrade, so the new generation always leads. Starting a newer
build therefore starts the upgrade, and older builds can never lead again; rolling back across a generation needs a
restore from backup. `PreparedUpgrade` is optional: a host that sets it before the node first follows its leader
chooses the transfer UUID. The node repeats its first offer unchanged, because the lease accepts only the transfer ID
proposed last and the leader drains for the first offer it accepted. Only an offer of a higher generation than the
leader's starts a handoff; among equal offers the first observed wins. The leader drains grants and transfers through
`IReplicationLeaderStorage.TransferAsync` (Azure native lease Change); the target proves ownership by renewal and then
activates. When the transfer fails, for example because storage is unreachable, the lease expires first.

A winner that took the lease from an older generation and lags the published history restarts at once instead of
waiting to execute: its application cannot run the older generation's input before its own schema exists. The
restarted process restores exactly the frozen published history, acquires the lease after expiry, publishes its schema
in `PrepareSchemaAsync` and starts its event loop from the retained input after the published `CommitUlong`.

Until then every other node of the new generation, also one replaced meanwhile, restores a history without the new
schema. Any of them may win the lease first and publish the schema. The others restore it by a restart: the coordinator
requests one as soon as the leader stored a schema commit newer than the node's canonical base, unless the leader is of a
newer generation than the node.

While `TryInitializeRelationsWithoutWriting` returns false and the event loop is stopped, return the restored history's
generation (`GetApplicationGeneration`) from `IReplicationNodeHost.AwaitingSchemaFrom`, and null otherwise. The
coordinator cannot see that by itself, and then also restarts such a node in two cases where it would wait forever:

- It wins the lease, lags the published history, and the leader before it was of the same generation but ended before it
  published the schema. The node could never catch up, and no other node could lead.
- It follows a leader of its own generation that restored a checkpoint later than the schema commit. That leader did not
  replay the commit, so it cannot announce it.

A node may call `ObjectDB.InitializeRelations` in any role and then run its event loop. If that commits a schema change
while a leader answers, the coordinator detaches the database: the node stops comparing it, reports `SchemaDetached` and
keeps serving locally. What happens next depends on the leader's generation:

- **Same or newer generation:** the node can no longer lead in this session. Once the leader has published a schema
  newer than the node's canonical base, the coordinator requests a restart, and the node restores it.
- **Older generation:** the node takes over by itself, as any higher generation does. On receiving the lease it selects
  its generation, which keeps older nodes from leading, and requests a restart, because its local history left the
  canonical one. The restarted process restores the frozen history, acquires the lease after expiry
  and publishes its schema.

A node that writes a schema
before it knows of any leader stays eligible, and if it wins the lease it publishes that schema itself; on a new
cluster the other nodes restart to restore it. A host that prefers not to diverge at all calls
`ObjectDB.TryInitializeRelationsWithoutWriting` and keeps its event loop stopped while that returns false.

Rolling schema upgrade under continuous input:

1. Start the upgraded build with its event loop stopped (`TryInitializeRelationsWithoutWriting` returns false); it
   restores and follows without executing, and publishes nothing.
2. It offers a handoff by itself. The old leader drains, stops publishing and transfers the lease; the upgraded node
   selects its generation, which permanently keeps older builds from leading.
3. If it lags the now frozen published history, it restarts at once on the same directory, restores exactly that
   history and acquires the lease after expiry. As leader it publishes its schema in `PrepareSchemaAsync` and starts
   its event loop from the retained input after the published `CommitUlong`.
4. Old nodes detach on the schema commit, stop reporting ready and keep serving running requests locally; replace
   them with upgraded nodes, which restore the schema commit and follow. With EventSourcing, `EventDetachmentOptions`
   lets an old node stop consuming at the first event it cannot read and drain before it restarts (see
   [ReplicationEventSourcing](ReplicationEventSourcing.md#detached-nodes-of-an-older-build)).

Leadership pauses for about one lease duration plus the restore; input received meanwhile is replayed from retention.
Old nodes may still publish input until they are replaced, and the new leader consumes it, so keep the input's types
(event, action input and action result classes) for at least one generation after the last build that uses them.

`SchemaDetached` is called when a leader of a newer generation announces a schema commit beyond the follower's canonical
base, before comparison, or when the follower commits a schema of its own (above). Report that database as local-only and keep serving its ordinary reads/writes; the node can no longer
become leader in this session. `DatabaseRemoved` means the selected database set no longer contains the database;
it stays application-owned and continues locally.

Pass the ObjectDB and a `publishLeakEvent` callback to `ReplicationMaintenance` to submit bounded
`LeakRemovalCandidates` as an application event. Transport its `EncodedKeys` and `KeyCount`, and apply it on every
replica with `ApplyTo(transaction)` inside that event's ordinary transaction and commit. The application owns ordering
and retries; do not use candidates after restoring a different database history. Replicated compaction disables
automatic leak erasure; standalone ObjectDB behavior is unchanged.

## Maintenance and authority

`CreateMaintenance` may construct `ReplicationMaintenance` with the existing file set, supplied canonical publisher,
an authority-bound `IReplicationStorage` (such as `AzureReplicationStorage`), scheduler, a `CheckpointPolicy` (or a
fixed checkpoint interval) and a positive deletion delay. The policy is evaluated on every poll from positions alone;
a due run of an unchanged database exports nothing but still deletes files whose deadline passed, so with the default
policy a superseded file is deleted between one deletion delay and that plus `MaximumInterval` after it was marked. The coordinator separately runs ordinary local `Compact` on every node every
`CompactionInterval` (default five minutes). These callbacks run within the coordinator's serialized leader publication lane. The publisher is borrowed:
do not dispose it, retain it for another leadership session or start a separate publication loop. The coordinator owns
the returned maintenance job. Jobs of different databases run concurrently, so one long or failing checkpoint never
delays the others; a shared `publishLeakEvent` callback may therefore be invoked concurrently for different databases.
Local compaction has separate lifetime/cancellation from remote publication.

`LeaseAuthority` is supplied by the coordinator. Applications/adapters may inspect its deadline/validity or fence it,
but its constructor and renewal operations are internal. Fencing is permanent. Provider port implementations must
honor the documented conditional-write, version-bound read and ambiguity contracts; public data records do not grant
authority. `LeaderRecord`, `LeaderCandidate` and `LeaseGrant` redact credentials from `ToString`; raw JSON/properties
still contain credentials and must not be logged by destructuring/serialization.

## Startup, shutdown and current limits

The hosted worker starts after Kestrel is listening. Missing routes and invalid/duplicate registration fail early.
Host stopping immediately fences lease authority and cancels coordination; the hosted task joins cleanup. A leader then
waits until its confirmation grants have run out (`ConfirmationDuration` at most) and releases its lease, so another node
leads about a second later instead of after the rest of the lease. Leader callbacks are cancelled when the stop begins
and have that long to end before another node may start them; replication does not wait for them. If the release fails,
or the process is killed before it, the lease expires as after a crash. A provider
ignoring cancellation cannot renew the old authority, but may still consume the host's shutdown deadline. Application
writers/readers and database disposal remain host-owned. Rebuild requests and fatal worker exits stop the host, even
when its background-failure policy is `Ignore`; the supervisor must implement process restart/termination policy.

Kestrel stops before the hosted services and waits for open requests up to `HostOptions.ShutdownTimeout` (30 s). No peer
request makes it wait: host stopping ends the leader session, and with it every held `ReplicationLeaderChannel` request
such as a backend action worker's exchange, and the event log's subscriptions (see [Event log](#event-log)). The
application must end its own long-lived responses on `IHostApplicationLifetime.ApplicationStopping`.

Coordinator transitions, lease selection/activation, peer sessions, comparers and HTTP wire DTOs remain
internal. The public surface provides application and provider integration, not independent election control.

Still pending: qualification with the production application's ordered execution, replay, schema lifecycle and
external effects. The sample ObjectDB application tests provide supporting evidence. Publication, with or without the preview suffix,
does not close the production-application blocker.

## Readiness and progress

`AddBTDBReplication` registers a thread-safe `ReplicationStatus` singleton and the standard ASP.NET health check
`btdb-replication` with the `ready` tag. Map it explicitly using the application's routing/access policy:

```csharp
app.MapHealthChecks("/health/ready", new Microsoft.AspNetCore.Diagnostics.HealthChecks.HealthCheckOptions
{
    Predicate = registration => registration.Tags.Contains("ready")
});
// Application diagnostics can read this without contacting storage or peers:
var status = app.Services.GetRequiredService<ReplicationStatus>().Current;
```

Each `ReplicationDatabaseStatus` separates the local completed cut (`LocalCommitted`), the cut compared with the
leader (`Compared`), the leader's own publication (`Published`) and `Canonical`: the end of this node's local TRL
known to be canonical on any role (restored, published by this node, or compared with a leader that had published
it). A restart restores at least the canonical history. `ReplicationStatus.WaitForCanonicalAsync(database,
position)` completes once `Canonical` reaches a local TRL position such as `LeaderTrlProgress.Position`, within
about one poll interval of publication; it fails once the database is removed or detached or the node stops or
requires a restart.

Readiness means restoration/initialization finished and the node can serve ordinary local work. Restore, activation,
schema detachment, restart and shutdown are unhealthy. A disconnected restored follower may remain ready: neither
live confirmation nor Blob publication is required for local work. This check does not grant leadership authority.
Shutdown clears readiness synchronously even if a provider ignores cancellation; late callbacks cannot restore it.

Each immutable sample reports the monotonic sample time, role and per-database completed local, compared and published
cuts plus removal/detachment flags. Null cuts are unavailable. `Compared` is historical byte equality, not an unexpired
confirmation grant. A follower whose local execution lags the leader still compares the complete local prefix the
leader's cut covers; `Compared` then reports the host's local progress at that cut. `Published` is available only from this node's active publisher. Local completed progress comes
from the host and does not claim reader visibility during virtual batching. Do not use these sampled cuts to gate
writes, confirmed-only reads or external effects. Samples update on coordinator transitions/polls; blocked operations
can make them stale. The application owns reader-visible progress and input lag reporting.

The host-scoped `BTDB.Replication` meter exports `btdb.replication.ready` (0/1), `btdb.replication.role`
(`ReplicationNodeRole` numeric value), and `btdb.replication.status.age` (seconds since the last sample), plus the
recovery counters that `ReplicationStatus` also exposes: `btdb.replication.restore.attempts`,
`btdb.replication.restore.failures`, `btdb.replication.restore.duration` (seconds of the completed restore),
`btdb.replication.leader.sessions`, `btdb.replication.leader.sessions.ended` and `btdb.replication.step.failures`.
Useful alerts: not ready for longer than the restore budget, growing restore or step failures (an unreachable leader
or storage), leader sessions ending while the process runs, a status age of more than a few seconds, and publication
lag reported by the application.
Instruments have no database/node/endpoint labels or credential values. Configure collection/export through the host's
normal .NET metrics pipeline. No diagnostic HTTP endpoint is automatically exposed.

## Pending-work deadlines and fatal recovery

Set `ReplicationNodeOptions.ProgressTimeouts` to a `ReplicationProgressTimeouts` with deployment-qualified activation
and publication no-progress budgets plus a fixed `RestartDelay`. All three values must be positive. The default is disabled; replication does not
infer an application handler timeout. When enabled, expiry calls `IReplicationNodeHost.RequestFatalRestart`. For example,
`new ReplicationProgressTimeouts(Activation: TimeSpan.FromMinutes(2), Publication: TimeSpan.FromMinutes(1),
RestartDelay: TimeSpan.FromSeconds(90))`; qualify these values for the deployment.

Activation starts its deadline after acquisition, before candidate preparation. Forward selection, canonical inventory
links, validated byte ranges, adoption and initialization/schema preparation/publication advance a local watermark.
Repeating earlier steps after I/O failure does not renew the budget. Each database gets a publication deadline only
when the coordinator observes a completed local cut beyond its publisher's confirmed cut. Confirmed cut advancement
extends that budget; reaching the local cut clears it. Staged upload bytes and ambiguous writes are not confirmed
publication. Choose a budget that accommodates the largest whole transaction's transfer and reconciliation.

On expiry, the coordinator permanently fences lease acquisition/renewal and publication and clears readiness before
scheduling `RequestFatalRestart` after `RestartDelay`. The delay runs on the injected scheduler, independently of
the stalled worker and its cancellation callbacks. Renewal stays disabled throughout the wait; other nodes can
acquire the lease after its provider-side expiry. Choose the delay to cover the provider lease lifetime and an
opportunity for healthy followers to acquire it. The host must immediately initiate bounded non-graceful termination/restart, must not wait for handlers or
coordinator disposal, and must never reuse the failed session. A bounded best-effort diagnostic flush may precede
termination. Merely calling `StopApplication` is insufficient when providers or handlers ignore cancellation.
The subprocess test host demonstrates an immediate process exit; production logging/termination policy belongs to
the application. Late provider replies cannot restore authority. Graceful shutdown cancels outstanding watchdogs. Once a watchdog has chosen fatal recovery, shutdown or a late
worker response cannot cancel its restart timer or make the coordinator return before the delay elapses.

These deadlines monitor activation and already-observed pending canonical publication. They do not classify application
failures, generate skip markers, watch idle input, or time follower restore. Application execution/commit arbitration
and all event timeouts/skips are application-owned, outside replication scope.
Set optional `ReplicationProgressTimeouts.Maintenance` to a positive no-progress budget for each remote maintenance
lane. It covers snapshot capture, checkpoint prerequisites, PVL placement/protection, KVI publication and cleanup.
Only forward completed steps extend the deadline; retries retain their watermark and completed-checkpoint cleanup
state. Idle intervals and the application-owned leak-event submission callback are excluded. Progress is measured
at whole-file/operation boundaries, so allow enough time for the largest PVL/KVI transfer or serialization. Expiry
uses the same immediate fencing and delayed fatal restart. Input retention remains application-owned. The injected
scheduler must continue servicing deadlines while a worker is blocked, and callbacks must be serialized as usual.

After restart, all required databases must restore before lease contention. Restore can be fast with small databases
or reusable cache, so it is not a guaranteed substitute for the delay. There is no persistent attempt counter,
backoff state file or activation-state storage registration. Crashes outside watchdog recovery are throttled by the
host supervisor's restart policy. Replication does not delay or skip application events.

## Application data in leader.json

`AddBTDBReplication` registers `ReplicationApplicationData`. Any node may read; only an active local leader may write.
The service exposes only the opaque `applicationData` field, not peer credentials or editing of protocol fields:

```csharp
var applicationData = app.Services.GetRequiredService<ReplicationApplicationData>();
var snapshot = await applicationData.ReadAsync(cancellation);
var value = snapshot.Value?.AsObject() ?? new System.Text.Json.Nodes.JsonObject();
value["mySetting"] = "myValue";
var outcome = await applicationData.TryWriteAsync(snapshot, value, cancellation);
```

Pass `null` to clear the value. A snapshot belongs to the service that read it. Each write uses its exact ETag plus the
current lease; a successful update increments leader-record revision and preserves term/session, database names and
all other fields. Concurrent writers cannot silently overwrite one another. New leaders preserve the application data.
Applications may read it during startup before restoring/processing input. Initialization/activating nodes, followers,
draining leaders and stopped/fenced sessions cannot use the write API.

`Applied` confirms the storage effect, not continued leadership. `Rejected` means this attempt was rejected (stale
version/session or no active local leadership). `Ambiguous` means the effect is unresolved: the original write might
still land. Retrying the same snapshot/value keeps the original CAS condition and can reconcile an exact already-landed
intent. Cancellation or an exception after dispatch can also leave an applied write. Do not blindly reread and reapply
an unresolved operation over newer state; the application must resolve its intended semantics. A later `Rejected`
result never proves that an earlier ambiguous attempt had no effect.

JSON updates are independent of database transactions. BTDB replication does not interpret the payload, enforce its
schema, expire it, observe application handlers, arbitrate event timeouts/commits, or skip events because of it. These
policies belong entirely to the application. The exception is `BTDB.Replication.EventSourcing`: with
`EventPoisonOptions` it keeps event skip decisions under the `btdbEventSkips` key, so keep `applicationData` an object
and preserve that key in application writes (see [ReplicationEventSourcing.md](ReplicationEventSourcing.md)). The existing activation/publication watchdogs monitor replication work only.

## Operational backup recovery

Scale the cluster to zero, copy the backup into primary Blob storage, then scale up. Startup restores and validates
all required databases before election. This procedure needs no additional backup-import API or forced stream reset.

## Delayed remote cleanup

Pass a positive retention interval (production assumes at least `TimeSpan.FromDays(1)`) as
`ReplicationMaintenance.deletionDelay`. The leader marks obsolete TRL/PVL/KVI in Blob metadata and later deletes only
the unchanged marked version after its deadline. A database whose TRL cut and files are unchanged is not exported again,
but cleanup still runs so marked files reach their deadline. Each database needs its own nonempty Azure prefix. The deadline survives process/leader replacement. The adapter's optional `TimeProvider` supplies UTC;
no Azure lifecycle policy is installed automatically. A new leader rechecks reused PVLs, clears their deletion mark,
and recopies missing files at fresh IDs. Old delayed deletes cannot remove a newly protected version.

Use `CanonicalTrlInventory.DiscoverAsync` on the Azure storage and bind the result with `storage.Bind(inventory)`
for restore, exposing native KVI/PVL and TRLs from the shared namespace. Native KVI references select the required
closure. Do not treat a missing original genesis alone as an empty database: `ResolveRecoveryRootAsync` locates the
oldest retained TRL and rejects a KVI with no TRL history. Native open rejects missing required history. The subprocess
host demonstrates startup without recovery-root metadata.

## Event log

`BTDB.Replication.EventLog` is an optional, Kafka-like log of opaque records in named topics. It can supply the
application's ordered input and its serializer metadata. Database replication does not depend on it. Each topic has
one owner node, fenced by the ETag of the topic's writable tail blob. Other nodes forward publications to the owner
and follow live records and heartbeats from it; a topic whose owner stays unreachable for `OwnerTimeout` is taken over.
An owner whose host begins to stop ends its peers' subscriptions and says so, and they take the topic over at once. A
node that learns it this way, or gives an unreachable owner up, cancels its submissions still on their way to that owner
and sends their records to the next one; each is committed once, also when the old owner had written it. Until its
disposal the old owner still serves submissions and its own publishers and readers, through its successor once there is
one.
The design and its limits are in
[EventLogImplementationPlan.md](../BTDB.Replication/EventLogImplementationPlan.md).

```csharp
var blobOptions = new BlobClientOptions();
blobOptions.Retry.MaxRetries = 0; // the log resolves ambiguous conditional writes itself
var container = new BlobServiceClient(accountUri, credential, blobOptions).GetBlobContainerClient("eventlog");
builder.Services.AddSingleton<IEventLogStorage>(new AzureEventLogStorage(container, "cluster-1"));
builder.Services.AddBTDBEventLog("https://node-1.internal:8443", apiKey, new EventLogOptions());
var app = builder.Build();
app.MapBTDBEventLog();

var events = app.Services.GetRequiredService<IEventLog>().GetTopic("events");
var offset = await events.PublishAsync(payload);                       // durable, exactly once per call
var end = (await events.GetBoundsAsync()).Next;                        // covers every completed receipt
await foreach (var record in events.ReadAsync(lastApplied + 1, end))   // replay to a captured end
    Apply(record.Offset, record.Payload);
await foreach (var record in events.ReadAsync(end, null, stopping))    // then follow live records
    Apply(record.Offset, record.Payload);
```

- **Endpoint and authentication.** The endpoint is this node's HTTP or HTTPS origin as peers reach it (plain HTTP
  only on a network the host trusts). Peers call `POST /_btdb/eventlog/v1/{submit,bounds,subscribe}` with the cluster's bearer key.
  Subscriptions are long streamed responses, so disable response buffering and idle timeouts in front of that path.
  The owner queues at most 1024 messages and `SubscriberBufferBytes` (default 64 MiB, one message always fits) for
  each live subscriber; a subscriber falling further behind is disconnected and catches up from storage.
- **Order and duplicates.** Publications that one process starts on a topic, each after the previous call returned,
  commit in call order. A failure or cancellation after dispatch means an unknown outcome, but a committed record
  exists once.
- **Offsets and replay.** Offsets start at 0 and are contiguous per topic; the application maps them to its event
  IDs. The application persists its applied offset with its own transaction, as with Kafka.
- **Bounds.** `GetBoundsAsync` on any node covers every receipt completed before the call, so it can serve as a read
  barrier. Concurrent calls share the work: on the owner a write or one tail check (a properties read) answers them
  all, and other nodes send one request to the owner at a time, which a call made meanwhile waits for. A call gives
  the owner's answer `OwnerTimeout` and then reads the topic's end from storage.
- **Storage.** Splits are at most `SplitCap` (256 KiB) and are sealed once less than `SealFreeSpace` remains. A record
  larger than a split gets its own sealed split, up to `MaxRecordSize` (default 51 MiB, admitting 50 MiB payloads).
  Use the same `MaxRecordSize` on all nodes: a publication round sent to a remote owner carries at most that many
  record bytes, and the HTTP transport sizes its peer message limit and the server's request body limit from it.
- **Merging and cleanup.** The owner merges sealed splits every `MergeInterval` (while it commits) into level-1 and
  level-2 objects (fan-out 16) and deletes covered objects after `DeletionDelay` (default one day). Without retention
  nothing is deleted before the record history is covered.
- **Retention.** Every topic keeps its whole history unless `EventLogOptions.Retention` returns limits for its name:
  `new EventLogRetention(MaxBytes: …, MaxAge: …)`, either or both. The owner's background pass then condemns whole
  sealed objects, oldest first, while the topic is larger than `MaxBytes` or its oldest object was last written more
  than `MaxAge` ago. The age is storage time, so it is approximate: a merged object counts from its merge. The latest
  split is never removed. Condemned objects leave `EventLogBounds.First` at once, so `ReadAsync` below it fails with
  `EventLogOffsetNotAvailableException`, and are deleted after `DeletionDelay`, so readers that already passed them
  finish. Give every node the same function, because whichever node owns a topic applies it. Never limit a topic that
  a database rebuilds itself from, such as the data and metadata topics of `EventPublisher`, which refuses to start
  when its metadata topic does not begin at 0. Limits suit coordination and notification topics whose consumers
  start from `Next` or from a recent cursor:

  ```csharp
  new EventLogOptions { Retention = topic => topic.StartsWith("presence.") ? new(MaxBytes: 64 << 20, MaxAge: TimeSpan.FromDays(7)) : null }
  ```
- **Pipelining.** A node keeps up to `MaxPublishRoundsInFlight` (default 64) publication rounds per topic in flight,
  so records published during the owner's storage write join its next write. Keep it above the expected number of
  concurrent publications per node; 1 restores strictly sequential rounds.
- **Commit window.** The owner may delay a write so records published in response to the previous commit join it,
  which helps request/response loops spread over nodes. By default it picks the window itself, up to
  `AdaptiveCommitLingerMax` (3 ms), from when records arrive after the moment a write would start: waiting `L` saves
  about one write for the share `f(L)` of records arriving within `L` and costs `L` for every record, so it opens only
  when `f(L) > L / write duration`. Independent arrivals never satisfy that, and sparse arrivals must also clear a
  Poisson significance margin. A nonzero `CommitLinger` sets a fixed window instead; `AdaptiveCommitLingerMax = 0`
  without it writes at once. Any window ends early once the queue fills the next batch (record count or remaining
  split room). See the [fixed](../BTDB.Replication/Measurements.md#commit-window) and
  [adaptive](../BTDB.Replication/Measurements.md#adaptive-commit-window) measurements.
- **Idle cost and liveness.** Followers of an idle topic do not touch storage. Its owner reads the tail's
  properties once per `HeartbeatInterval` (default 1 s) to detect a takeover. Its merge pass, checked every
  `MergeInterval` (default 30 s), lists the topic only after the owner committed something since the last pass or
  when a deletion deadline is due, so an idle topic is not listed. A topic without a reachable owner, for example
  after its owner restarted and nothing was published since, is taken over by a node following it live or by the
  restarted node when a peer contacts it, so it returns to that cost. A longer `HeartbeatInterval` lowers the owner's
  request rate proportionally, but an idle deposed owner and its subscribers notice a takeover up to that much later,
  and `OwnerTimeout` (must exceed it; default 3 s) must grow with it, which delays failover of followers and
  publishers. `MergeInterval` affects only how soon an active topic is merged and cleaned up.
- **Benchmarks.** `DBBenchmark eventlog-e2e` measures publish-to-all-nodes latency, `DBBenchmark catchup` the cost
  of `GetBoundsAsync` used as a read barrier ([results](../BTDB.Replication/Measurements.md#catching-up-before-a-read)),
  and `DBBenchmark eventlog-storage` the storage primitives on Azure. `EventLogBench` measures latency and
  throughput of 1–4 nodes on Kubernetes, including event-sourcing consumption
  ([results](../BTDB.Replication/Measurements.md#event-log-on-aks)).
