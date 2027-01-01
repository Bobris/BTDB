# A ready-made replication node

`BTDB.Replication.Node` composes the replication family into one ASP.NET Core registration. An application built on
[typed events](ReplicationEventSourcing.md) and [backend actions](BackendActions.md) otherwise writes the same few
hundred lines itself: an `IReplicationNodeHost` that restores the database and starts the event publisher, the choice
between file-system and Azure storage, the single-node and cluster registrations, the backend actions host, readiness,
the Data Protection key ring and a storage report. The package does it once, with defaults suited to a server.

It is opinionated: one database (`main`), one EventLog topic for it (`data`), one storage location shared by the
cluster. An application that needs several databases or its own storage layout composes the lower packages itself, as
the [hosting guide](ReplicationHosting.md) describes.

## Install

```sh
dotnet add package BTDB.Replication.Node
dotnet add package BTDB.SourceGenerator
```

Enable `<AllowUnsafeBlocks>true</AllowUnsafeBlocks>` in the application `.csproj` (required by `BTDB.SourceGenerator`
for generated relation and object metadata):

```xml
<PropertyGroup>
    <AllowUnsafeBlocks>true</AllowUnsafeBlocks>
</PropertyGroup>
```

The package brings `BTDB.Replication.Http`, `BTDB.Replication.Azure`, `BTDB.Replication.EventSourcing` and
`BTDB.BackendActions` at the same version. `BTDB.SourceGenerator` generates the metadata of the application's events and
backend actions.

## One node

```csharp
var builder = WebApplication.CreateBuilder(args);
builder.AddBTDBNode(new BTDBNodeOptions
{
    ClusterId = "todo",
    ApplicationGeneration = 1
}, builder.Configuration.GetSection("Todo"));
var app = builder.Build();
app.UseBTDBNode();
app.MapBTDBHealthChecks();
app.MapPost("/api/todos", async (NewTodo todo, CancellationToken cancellation) =>
    await Ambient.PublishAndWaitEventAsync(new TodoAdded { Title = todo.Title }, cancellation))
    .WithBTDBQuery()
    .WithBTDBExceptionMapping();
app.Run();
```

Without `Cluster` the node needs no peers and no HTTP routes of its own: it keeps everything in `DataDirectory`
(`data` under the content root by default) and leads at once. `BTDBNodeOptions` is a `record` (`with`-cloneable), and
`ApplicationGeneration` must be positive (starting at `1`). Passing an `IConfiguration` section to `AddBTDBNode` binds
`DataDirectory`, `BlobSpoolDirectory`, `FlushToDisk`, `DataEventLogRetention`, `ActionWorkerCpu`, `ActionRunWorker`,
`DeletionDelay`, `LeaseDuration`, `PeerPort`, `EnablePoisonEventSkipping`, `DataProtection` and `Cluster` (merging with
any code-specified `Cluster` defaults, and ignoring an all-empty `Cluster` section) without reflection so the
application does not need to duplicate those settings in its own options class. The overload
`AddBTDBNode(options, configuration, out BTDBNodeInfo info)` also outputs the resolved `NodeId`, `IsCluster`, `PeerUrl`
and `DataDirectory` before `builder.Build()` (for example for telemetry resource attributes or option validation) and
registers `BTDBNodeInfo` in DI. `AddBTDBNode` works with any `IHostApplicationBuilder`, so a worker without a web server
can host a single node too.

Relations, event handlers (`IEventHandler<TEvent>`, `IEventHandler<TEvent, TResult>`) and backend action handlers
(`IActionHandler<TInput, TResult>`, `IActionHandler<TInput>`, `IConsumeActionHandler<TInput>`) are discovered by
`BTDB.SourceGenerator` automatically. Annotate a handler with `[ManualEventHandler]` or `[ManualActionHandler]` to
exclude it from automatic discovery, and use `[ActivatorUtilitiesConstructor]` when a handler has multiple constructors.
If your domain types live in separate assemblies that may not have been loaded yet, list them in `DomainAssemblies` so
`AddBTDBNode` runs their module initializers before discovery (it also runs them for `Upgrade` and any explicit
`Relations`). When neither `Relations` nor `RelationNamespaces` is set, every source-generated relation interface is
initialized; set `RelationNamespaces` (exact namespace or nested sub-namespaces, e.g. `["MyApp.Domain"]`) to scope
relation discovery, `Relations` for an explicit list (setting both combines them), and `HandlerNamespaces` /
`HandlerFilter` to scope discovered event and action handlers. `BackendActions.RelationTypes` are always added. Handlers
are registered in the DI container automatically using source-generated AOT-safe factories (existing registrations in the
container win). Setting `Handlers` overrides event handler discovery with a custom `EventDispatcher`, and registering a
custom `BackendActions` singleton before `AddBTDBNode` overrides action handler discovery. Action handlers may take
`BackendActions` in their constructor, for example to enqueue a follow-up from `OnFinished`.

### Serving requests

`BTDBNode.IsReady` is true once the startup replay is visible, replication is ready and all registered
`IBTDBNodeInitializer`s (`AddBTDBNodeInitializer<T>()` or delegate overload) have finished (and false while restoring,
activating, detached during a rolling upgrade, restarting or stopping, and from the moment the node meets an event its
build cannot read). `UseBTDBNode()` automatically answers
`503 Service Unavailable` (with `Cache-Control: no-store` and `Retry-After: 1`) while `IsReady` is false so a reverse
proxy configured to retry on 503 immediately forwards the request to a ready node. Peer routes, health checks
(`MapBTDBHealthChecks()`) and endpoints marked with `.AllowWhenNotReady()` stay reachable while not ready.

Add `.WithBTDBQuery()` to an endpoint or route group, or decorate an MVC Controller, action, Razor Page, SignalR hub or
gRPC service with `[BTDBQuery]`, to open a BTDB query scope automatically (and answer 503 when not ready), then use
`Ambient.Relation<T>()` for reads, `Ambient.PublishAndWaitEventAsync` (or injected `IEventPublisher`) for writes and
`BackendActions.EnqueueAsync` for actions directly inside the handler. Both `Ambient.Publish*` and `IEventPublisher`
refresh an active query scope's read snapshot after an event is consumed. For a read that must see a write made
through another node, such as a fetch after a push that the load balancer sent elsewhere, use `.WithBTDBCatchUp()`
instead of `.WithBTDBQuery()`, or `[BTDBQuery(CatchUp = true)]`: before the handler runs, the node waits until it
has every event the cluster had accepted (`Ambient.CatchUpAsync`, `ReplicationEventSourcing.md`). It waits at most
20 seconds by default (`.WithBTDBCatchUp(timeout)`, `CatchUpTimeoutSeconds`); when the catch-up fails or takes
longer, the handler still runs on the node's data, which may miss recent events, and the node logs a warning naming
the path and counts it in `btdb.node.catch_up.failures`. An aborted request ends without running the handler. A
handler that prefers an error to a possibly stale read calls `Ambient.CatchUpAsync()` itself. On a single node a
catch-up costs nothing; in a cluster at most one request to the data topic's owner, shared by concurrent requests.
Call `Ambient.TemporaryCloseTransaction()` before slow external I/O or streaming blob reads so a read snapshot is not
held open across long waits. Add `.WithBTDBExceptionMapping()` to map `ArgumentException` to `400 Bad Request`,
`EventTooLargeException` to `413 Payload Too Large`, and the `TimeoutException` of a node that stopped consuming (wrapping
`EventConsumptionStoppedException`) to `503 Service Unavailable`.

For background services or manual control:

- `BTDBNode.Ready` completes with the running `EventPublisher` once startup replay, replication readiness and
  initializers have finished; `WaitUntilReadyAsync` waits until `IsReady` is currently true (including recovery after a
  transient non-ready state); `Publisher` returns the publisher once replay finished (or null before that);
  `LastAppliedEventId` returns the current cursor (0 before startup).
- `StartQueryAsync` opens a query scope (zero-allocation fast path once started, otherwise awaits `Ready` first);
  `TryStartQuery(out var scope)` opens a query scope only while `IsReady`.
- `BTDBNode` itself implements `IEventPublisher` (`PublishAsync`, `PublishAndWaitAsync`, `WaitForAppliedAsync`,
  `CatchUpAsync`, also registered as `IEventPublisher` in DI), and binds `BackendActions.DefaultPublisher` so
  `BackendActions.EnqueueAsync` / `CancelAsync` / `SuspendAsync` also work outside an ambient query scope. Inside an
  `IBTDBNodeInitializer`, `StartQueryAsync` and `IEventPublisher` methods dispatch directly to the running publisher
  without deadlocking on `Ready` (note that every node in a cluster runs initializers on startup, so published seed
  events should be idempotent).
- `RunWhileLeaderAsync` waits for readiness and runs a leader callback once per leader session, stopping cleanly on
  node shutdown as well as caller cancellation.
- `WatchChangesAsync(heartbeatInterval, cancellation)` yields `NodeChangeNotification(EventId, IsHeartbeat)` items for
  Server-Sent Events or live cache invalidation, ending cleanly on cancellation, detachment or as soon as the host
  begins to stop, so a response that streams it does not hold the host for its shutdown timeout. End other long-lived
  responses on `IHostApplicationLifetime.ApplicationStopping` yourself.
- `GetClusterStatus()` returns a `NodeClusterStatusDto` snapshot (including `LivePeerUrls` in cluster mode) safely even
  before readiness (`MapBTDBClusterStatusEndpoint()` exposes it), `GetActionsOverviewAsync()` queries the active backend
  actions coordinator's overview (`MapBTDBActionsOverviewEndpoint()` exposes it), and `SkipEventAsync(eventId, reason)`
  records an operator poison-event skip on the active leader.

`NodeId`, `Endpoint`, `PeerUrl` (null on a single node), `IsCluster`, `Role` (`Restoring`, `Follower`, `Activating`,
`Leader`, ...), `GetLivePeers()`, `TryGetPeerUrl(nodeId, out peerUrl)`, `LeaderPeerUrl` and `Canonical` describe the
node.

## What it registers

| Part | Registration |
| --- | --- |
| Replication | `AddBTDBReplicationSingleNode`, or `AddBTDBReplication` in a cluster: a 100 ms poll, a 250 ms lease retry, 2 s requests, 1 s confirmation, 1000 ppm clock drift, a 250 ms safety margin and optional `ProgressTimeouts`. |
| EventLog | `AddBTDBEventLogSingleNode`, or `AddBTDBEventLog(PeerUrl, PeerKey)` in a cluster, with `BTDBNodeOptions.EventLog` (sharing a DI-registered `TimeProvider` instance when not overridden) and `DataEventLogRetention` (30 days by default for the `data` topic; `null` keeps it forever). |
| The node | `BTDBNode` as `IReplicationNodeHost`, `IEventPublisher` and as a hosted service, registered after replication so it stops first. Deterministic consume failures, unreadable events, skipped events, role transitions and startup discovery summaries are logged automatically; `ConfigureEventPublisher`, `TypeNameMapper`, `ConfigureObjectDB` and `EnablePoisonEventSkipping` customize publisher and database behavior. |
| Peer HTTP | `BTDBPeerHttp`: a shared `HttpClient` carrying `Bearer <PeerKey>` in cluster mode (HTTP/2 with HTTP/1.1 fallback, no redirects or cookies, 3 s connect timeout, infinite request timeout, customizable via `ConfigurePeerHttpHandler`), `IsAuthorized(HttpContext)`, `BuildUri`, `TryBuildPeerUri(nodeId, pathAndQuery, out uri)` and `BuildPeerUri`. `ReplicationLeaderChannel` is also available in DI for lease-fenced follower-to-leader RPCs. |
| Backend actions | `BackendActions` (with `DefaultPublisher` bound and `OnFinishedFailed` / `OnScheduledStartFailed` logged by default) and a hosted `NodeActionsService` / `BackendActionsHost`: a 10 s worker timeout, a 15 s lease, a 3 s poll, `ActionWorkerCpu` (default: 100 CPU units per core, at least 1000) and `ActionRunWorker` (default: true); `ConfigureActions` adjusts them. |
| Readiness & metrics | The health check `btdb-node` (tagged `ready`, reporting phase reason and node data) and node metrics on meter `BTDB.Replication.Node` (`BTDBNodeHosting.MeterName`: `btdb.node.leader`, `btdb.node.ready`, `btdb.node.role`, `btdb.node.live_peers`, `btdb.node.events.applied` gauge, `btdb.node.restore.duration`, `btdb.node.restore.attempts`, `btdb.node.restore.failures`, `btdb.node.leader.sessions`, `btdb.node.leader.lost_sessions`, `btdb.node.replication.failed_steps`, the catch-up histograms `btdb.node.catch_up.duration` (s, successful ones) and `btdb.node.catch_up.lag` (events not applied yet when a catch-up learned its target) and the counter `btdb.node.catch_up.failures` (tag `reason`: `error`, or `timeout` when the HTTP helper stopped waiting), tagged with `btdb.node.instance` and `btdb.node.id`). Backend actions metrics use `BackendActionsHost.MeterName` (`"BTDB.BackendActions"`) via `IMeterFactory` with the same `btdb.node.instance` and `btdb.node.id` tags. `BTDBNodeHosting.MeterNames` lists all three meters (`BTDB.Replication.Node`, `BTDB.Replication`, `BTDB.BackendActions`). |
| Storage & blobs | `NodeStorage`, `INodeBlobStore` (content-addressed SHA-256 blobs under `blobs/`, spooling uploads in `<DataDirectory>/tmp` or `BlobSpoolDirectory`), `NodeStorageReport` and `BTDBNodeJsonContext` (`StorageReportDto`, `StorageBlobsDto`, `StorageLeaderDto`, `StorageVersionsDto`, `NodeClusterStatusDto`, `ActionsOverview`, inserted into ASP.NET Core HTTP JSON options). |
| Data Protection | Application name `ClusterId` and the key ring in the shared storage, so a cookie one node made is readable on every node; `DataProtection = false` leaves it to the application. |
| Time | `TimeProvider.System`, unless the application registered another. |

Hosted services that the application registers after `AddBTDBNode` stop before the node, while the publisher still
runs. Liveness should run no checks: a node that restores or catches up must not be killed for it.

## A cluster

A cluster node needs an identity, its peer address and the shared key, usually bound from configuration:

```json
{
  "Cluster": {
    "NodeId": "todo-0",
    "PeerUrl": "https://todo-0.todo-peers:8443",
    "PeerKey": "<from a secret>",
    "Azure": { "ServiceUri": "https://account.blob.core.windows.net", "KeyVaultKey": "https://vault.vault.azure.net/keys/dataprotection" }
  }
}
```

- `NodeId` is unique and stable across restarts, such as a StatefulSet pod name.
- `PeerUrl` is the node's origin as other nodes reach it (trailing slashes are normalized). Use HTTPS between machines
  when the pod network is untrusted, as every peer request carries the peer key. Optionally set `PeerPort` to restrict
  peer routes to a dedicated internal Kestrel port.
- `PeerKey` authenticates the nodes' requests to each other.
- `Azure` holds the shared state in one Blob container: set `ConnectionString` (Azurite locally) or `ServiceUri`.
  With `ServiceUri` the node authenticates with `BTDBNodeOptions.AzureCredential`, defaulting to
  `WorkloadIdentityCredential` when AKS injected a workload identity (`NodeStorage.HasWorkloadIdentity`), and
  `DefaultAzureCredential` otherwise (for local development against live Azure). `Container` defaults to `ClusterId`;
  when `CreateContainerIfNotExists` is true (default), the container is checked/created asynchronously during startup
  using the retry-enabled client (tolerating 403 when container-scoped RBAC grants blob operations only). `KeyVaultKey`
  wraps the Data Protection key ring at rest, so whoever reads the container cannot forge a cookie without the vault too.
- `SharedDirectory` replaces `Azure` for nodes of one process, such as tests. It is relative to the content root.

`UseBTDBNode()` installs the 503 readiness gate, `[BTDBQuery]` / `.WithBTDBQuery()` query-scope middleware (active on
both single-node and cluster hosts) and, in a cluster, maps the peer routes under `/_btdb` (replication and the
EventLog). Nodes call each other directly, so it answers 404 to any request for them that came through a reverse proxy
(recognised by `X-Forwarded-For` or RFC 7239 `Forwarded`) or arrived on a port other than `PeerPort` when set. Pass the
application's own peer-only prefixes too, such as `app.UseBTDBNode("/internal")`: in a cluster `UseBTDBNode` answers
404 when proxied or on the wrong port and 401 unless the request carries `Authorization: Bearer <PeerKey>` (verified in
constant time), while allowing authenticated peer calls even when `!IsReady`; in single-node mode those prefixes always
answer 404. Use the registered `BTDBPeerHttp` (`Client`, `TryBuildPeerUri`, `BuildPeerUri` and `BuildUri`) to call peer
routes between nodes. Call `UseBTDBNode` before `UseForwardedHeaders`, which consumes `X-Forwarded-For`, and avoid
calling an explicit `app.UseRouting()` after `UseBTDBNode()` (if an application must call `UseRouting()` later, also
call `app.UseBTDBQuery()` after `UseRouting()`). Forgetting `UseBTDBNode()` in a clustered web application fails startup
with a clear error (and logs a warning in single-node web applications).

`AddBTDBNode` validates options upfront before opening storage: it rejects `ApplicationGeneration == 0`, non-positive
`DeletionDelay`, `LeaseDuration` (or outside 15–60 whole seconds on Azure), `ActionWorkerCpu <= 0`, invalid `PeerPort`,
a cluster without `NodeId`, valid `PeerUrl` and `PeerKey`, Azure options with both or neither way to connect, a cluster
without `Azure` or `SharedDirectory`, and a second node in one host.

## Storage

Every node keeps its own cache of the database in `<DataDirectory>/cache` and spools streaming blob uploads in
`<DataDirectory>/tmp` (overridable with `BlobSpoolDirectory`). The state the nodes share lies under the same relative
keys in either storage:

| Key | Content |
| --- | --- |
| `cluster/leader.json` (Azure) or `leader/` (local) | The leader document and lease (`LeaseDuration`, 15 s by default). |
| `eventlog/` | The EventLog; sealed objects of the `data` topic are kept for `DataEventLogRetention` (30 days by default; `null` keeps the whole history forever). |
| `events/data.layer2` | The Layer2 metadata of the events' types. |
| `db/main/` | The canonical database files. |
| `blobs/` | Content-addressed immutable binary blobs stored through `INodeBlobStore` (`blobs/{sha256[..2]}/{sha256}`). |
| `dataprotection/keys.xml` (Azure) or `keys/` (local) | The Data Protection key ring. |

A single node keeps the shared state in `<DataDirectory>/shared` and its key ring in `<DataDirectory>/keys`. On Azure,
replication's clients never retry, because BTDB reconciles ambiguous conditional writes itself, and the lease uses a
client of its own, so a slow upload cannot delay a renewal.

`INodeBlobStore` stores content-addressed binary payloads keyed by lowercase hex SHA-256 in the node's backing storage
(`PutAsync(Stream, maxBytes)`, `PutAsync(ReadOnlyMemory<byte>)`, `PutVerifiedFileAsync`, `ExistsAsync`,
`GetLengthAsync`, `OpenReadAsync`, `DeleteAsync`), with `BlobHash.IsValid` and `BlobHash.SpoolAsync` for streaming
verification before storing (and fsync before rename on local storage when `FlushToDisk` is true). The application may
also keep other objects beside these, under another prefix: `NodeStorage.Container` is a client of the container with
the SDK's ordinary retries (null on local storage) and `NodeStorage.Directory` the shared directory (null on Azure).
`Kind` and `Location` describe the storage without any credential.

`NodeStorageReport.ReadAsync` lists what the storage holds: the database files with their types and states, the
EventLog's objects and metadata blob, `blobs/` count and total size (`Blobs`), and the non-credential `leader.json`
summary (`Leader`: term, revision, application generation and leader node ID). `ReadVersionsAsync` counts earlier and
soft-deleted blob versions by prefix, on Azure only. Their DTOs (`StorageReportDto`, `StorageBlobsDto`,
`StorageLeaderDto`, `StorageVersionsDto`, `NodeClusterStatusDto`, `ActionsOverview`) are registered via
`BTDBNodeJsonContext` and can be exposed directly with `MapBTDBStorageEndpoints(prefix, allowWhenNotReady: true)`,
`MapBTDBClusterStatusEndpoint(pattern, allowWhenNotReady: true)` and `MapBTDBActionsOverviewEndpoint(pattern)`
(returning route builders for adding administrator authorization; pass `allowWhenNotReady: false` when that
authorization reads from the database).

## Upgrades, resilience and restarts

Raise `ApplicationGeneration` with every change to persisted relations, and only then
([details](#changes-that-need-a-new-generation)). Only a leader writes the schema: it calls
`InitializeRelations` with `Relations`, the generation and `Upgrade`, which moves data from an older generation when
adding relations, fields and indexes is not enough. Any other node starts the application once its restored history
holds the schema. A node of a newer generation therefore waits, not ready, takes over from the older leader by itself
and publishes the schema. Other nodes of that generation that restored before the schema was published restart once to
restore it, so any number of nodes may be replaced at the same time. Older builds stop consuming at the first event
they cannot read, let running requests finish and restart, and can never lead again.

### Changes that need a new generation

Only a change of relations needs one: a relation added or removed, or a stored relation whose primary key, `InKeyValue`
fields, secondary indexes or value fields changed. A node of the same generation cannot write such a schema, so it waits,
not ready, for as long as an older build leads.

Other changes keep the generation: endpoints, queries, `Validate`, `ExecuteAsync`, and new event or backend action
types. An older build cannot read an event of a new type, or one that carries a new action input or result type. Every
older node, the leader included, stops consuming at that event, is not ready from then on and answers 503, so only
nodes of the newer build serve. Its process restarts after `EventDetachmentOptions.DrainTimeout` (30 s), and it gets
past the event only once a node of the newer build leads and has published history beyond it. Publish a new type only
once enough nodes of the newer build run to carry the traffic. After a new backend action type, a restarted older node
serves until the next event of such an action, where it stops again. Replace it soon.

Removing a type is the same in reverse: nodes without the handler of a backend action type, or without an event type,
stop at its next event. If no node with it is left, none gets past that event. First release a build that no longer
publishes the event, enqueues the action or has its schedule, and remove the type once none of its actions remain and
every node runs that build.

The behaviour of an existing event must stay logically the same, in `Consume`, `OnFinished` and consume-only actions,
even when a new generation changes how the relations store its result. Publish a new event type for different behaviour.
Within one generation the builds must also make the same writes in the same order: the comparison with the leader finds
any difference and restarts the follower, again after each such event, until every node runs the same build.

For long-lived production clusters:

- Set `TypeNameMapper` (and `ConfigureObjectDB` for `IType2NameRegistry`) when renaming persisted event or relation
  types across generations.
- Set `EnablePoisonEventSkipping = true` (optionally tuned via `ConfigureEventPublisher`) so events that repeatedly
  crash or fail fatally are skipped cluster-wide via `leader.json`, and use `BTDBNode.SkipEventAsync` for manual
  operator skips on the active leader.
- Set `ProgressTimeouts` to enable replication activation, publication and maintenance watchdogs; if progress stalls,
  the node fences authority immediately and ends the process with exit code 75 (`RequestFatalRestart`) so its
  orchestrator starts a fresh pod.

The node stops the host (`IHostApplicationLifetime.StopApplication`) when replication asks for a restart or the
application fails.

## Testing

For ASP.NET Core integration tests (such as `WebApplicationFactory<Program>`):

1. Point `DataDirectory` at an isolated per-test temporary directory and set `FlushToDisk = false` (and optionally
   `DataProtection = false`) via configuration overrides so tests never touch the project's local `data/` directory or
   collide when running in parallel.
2. Register a fake `TimeProvider` singleton before `AddBTDBNode` when testing delayed or scheduled backend actions
   (shared automatically with `EventPublisher`, `BackendActionsHost`, `EventLog` and `NodeStorageReport`).
3. Await `await factory.Services.GetRequiredService<BTDBNode>().WaitUntilReadyAsync()` before issuing HTTP requests so
   the readiness gate does not answer `503` during startup.

## Demo

[TodoDemo](../TodoDemo/README.md) is a complete application on this package: a todo list with events, a backend
action, live updates over Server-Sent Events (`BTDBNode.WatchChangesAsync`), the storage report and a Solid 2.0
frontend, runnable as one node or as a cluster over Azurite.
