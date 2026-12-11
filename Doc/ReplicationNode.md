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
    .WithBTDBQuery();
app.Run();
```

Without `Cluster` the node needs no peers and no HTTP routes of its own: it keeps everything in `DataDirectory`
(`data` under the content root by default) and leads at once. Passing an `IConfiguration` section to `AddBTDBNode`
binds `DataDirectory`, `FlushToDisk`, `DataEventLogRetention`, `ActionWorkerCpu` and `Cluster` from configuration so the
application does not need to duplicate those settings in its own options class. The overload
`AddBTDBNode(options, configuration, out BTDBNodeInfo info)` also outputs the resolved `NodeId`, `IsCluster`, `PeerUrl`
and `DataDirectory` before `builder.Build()` (for example for telemetry resource attributes or option validation) and
registers `BTDBNodeInfo` in DI. `AddBTDBNode` works with any `IHostApplicationBuilder`, so a worker without a web server
can host a single node too.

Relations, event handlers (`IEventHandler<TEvent>`, `IEventHandler<TEvent, TResult>`) and backend action handlers
(`IActionHandler<TInput, TResult>`, `IActionHandler<TInput>`, `IConsumeActionHandler<TInput>`) are discovered by
`BTDB.SourceGenerator` automatically. If your domain types live in separate assemblies that may not have been loaded yet, list them in
`DomainAssemblies` so `AddBTDBNode` runs their module initializers before discovery (it also runs them for `Upgrade` and
any explicit `Relations`). When neither `Relations` nor `RelationNamespaces` is set, every source-generated relation
interface is initialized; set `RelationNamespaces` (exact namespace or nested sub-namespaces, e.g. `["MyApp.Domain"]`)
to scope discovery, or `Relations` for an explicit list (setting both combines them). `BackendActions.RelationTypes` are
always added. Handlers are registered in the DI container automatically using source-generated AOT-safe factories
(existing registrations in the container win). Setting `Handlers` overrides event handler discovery with a custom
`EventDispatcher`, and registering a custom `BackendActions` singleton before `AddBTDBNode` overrides action handler
discovery. Action handlers may take `BackendActions` in their constructor, for example to enqueue a follow-up from
`OnFinished`.

### Serving requests

`BTDBNode.IsReady` is true once the startup replay is visible, replication is ready and all registered
`IBTDBNodeInitializer`s (`AddBTDBNodeInitializer<T>()` or delegate overload) have finished (and false while restoring,
activating, detached during a rolling upgrade, restarting or stopping). `UseBTDBNode()` automatically answers `503 Service
Unavailable` while `IsReady` is false so a reverse proxy configured to retry on 503 immediately forwards the request to
a ready node. Peer routes, health checks (`MapBTDBHealthChecks()`) and endpoints marked with `.AllowWhenNotReady()`
stay reachable while not ready.

Add `.WithBTDBQuery()` to an endpoint or route group to open a BTDB query scope automatically (and answer 503 when not
ready), then use `Ambient.Relation<T>()` for reads, `Ambient.PublishAndWaitEventAsync` for writes and
`BackendActions.EnqueueAsync` for actions directly inside the handler. For background services or manual control,
`BTDBNode.Ready` completes with the running `EventPublisher` once startup replay, replication readiness and initializers
have finished, `WaitUntilReadyAsync` waits until `IsReady` is currently true (including recovery after a transient
non-ready state), `Publisher` returns the publisher once replay finished (or null before that), `StartQueryAsync` opens
a query scope (zero-allocation fast path once started, otherwise awaits `Ready` first), `TryStartQuery(out var scope)`
opens a query scope only while `IsReady`, `RunWhileLeaderAsync` waits for readiness and runs a leader callback once per
leader session, `GetClusterStatus()` returns a `NodeClusterStatusDto` snapshot safely even before readiness, and
`BTDBNode` itself implements `IEventPublisher` (`PublishAsync`, `PublishAndWaitAsync`, `WaitForAppliedAsync`, also
registered as `IEventPublisher` in DI).

`NodeId`, `Endpoint`, `PeerUrl` (null on a single node), `IsCluster`, `Role` (`Restoring`, `Follower`, `Activating`,
`Leader`, ...) and `Canonical` describe the node.

## What it registers

| Part | Registration |
| --- | --- |
| Replication | `AddBTDBReplicationSingleNode`, or `AddBTDBReplication` in a cluster: a 100 ms poll, a 250 ms lease retry, 2 s requests, 1 s confirmation, 1000 ppm clock drift and a 250 ms safety margin. |
| EventLog | `AddBTDBEventLogSingleNode`, or `AddBTDBEventLog(PeerUrl, PeerKey)` in a cluster, with `BTDBNodeOptions.EventLog` and `DataEventLogRetention` (30 days by default for the `data` topic; `null` keeps it forever). |
| The node | `BTDBNode` as `IReplicationNodeHost`, `IEventPublisher` and as a hosted service, registered after replication so it stops first. |
| Peer HTTP | `BTDBPeerHttp`: a shared `HttpClient` carrying `Bearer <PeerKey>` in cluster mode (no redirects or cookies, 3 s connect timeout, infinite request timeout) and `IsAuthorized(HttpContext)` / `BuildUri`. |
| Backend actions | `BackendActions` and a hosted `BackendActionsHost`: a 10 s worker timeout, a 15 s lease, a 3 s poll and `ActionWorkerCpu` (default: 100 CPU units per core, at least 1000); `ConfigureActions` adjusts them. |
| Readiness & metrics | The health check `btdb-node` (tagged `ready`) and node metrics on meter `BTDB.Replication.Node` (`BTDBNodeHosting.MeterName`: `btdb.node.leader`, `btdb.node.ready`, `btdb.node.events.applied`, `btdb.node.restore.attempts`, `btdb.node.restore.failures`, `btdb.node.leader.sessions`, `btdb.node.leader.lost_sessions`, `btdb.node.replication.failed_steps`, tagged with `btdb.node.instance` and `btdb.node.id`). Backend actions metrics use `BackendActionsHost.MeterName` (`"BTDB.BackendActions"`) with the same node tags. |
| Storage & blobs | `NodeStorage`, `INodeBlobStore` (content-addressed SHA-256 blobs under `blobs/`), `NodeStorageReport` and `BTDBNodeJsonContext` (`StorageReportDto`, `StorageVersionsDto`, `NodeClusterStatusDto`, added to ASP.NET Core HTTP JSON options). |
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
- `PeerUrl` is the node's origin as other nodes reach it, on the port it serves everything on. Use HTTPS between
  machines: every peer request carries the peer key.
- `PeerKey` authenticates the nodes' requests to each other.
- `Azure` holds the shared state in one Blob container: set `ConnectionString` (Azurite locally) or `ServiceUri`.
  With `ServiceUri` the node authenticates with `BTDBNodeOptions.AzureCredential`, by default the pod's workload
  identity (`WorkloadIdentityCredential`; `NodeStorage.HasWorkloadIdentity` tells whether AKS injected one).
  `Container` defaults to `ClusterId` and is created when missing. `KeyVaultKey` wraps the Data Protection key ring at
  rest, so whoever reads the container cannot forge a cookie without the vault too.
- `SharedDirectory` replaces `Azure` for nodes of one process, such as tests. It is relative to the content root.

`UseBTDBNode()` installs the 503 readiness gate (active on both single-node and cluster hosts) and, in a cluster, maps
the peer routes under `/_btdb` (replication and the EventLog). Nodes call each other directly, so it answers 404 to any
request for them that came through a reverse proxy, recognised by `X-Forwarded-For`, which a proxy always adds and a
client cannot remove. Pass the application's own peer-only prefixes too, such as `app.UseBTDBNode("/internal")`: in a
cluster `UseBTDBNode` answers 404 when `X-Forwarded-For` is present and 401 unless the request carries
`Authorization: Bearer <PeerKey>` (verified in constant time), while allowing authenticated peer calls even when
`!IsReady`; in single-node mode those prefixes always answer 404. Use the registered `BTDBPeerHttp` (`Client` and
`BuildUri`) to call peer routes between nodes. Call `UseBTDBNode` before `UseForwardedHeaders`, which consumes
`X-Forwarded-For`.

`AddBTDBNode` rejects a cluster without `NodeId`, `PeerUrl` and `PeerKey`, Azure options with both or neither way to
connect, a cluster without `Azure` or `SharedDirectory`, and a second node in one host.

## Storage

Every node keeps its own cache of the database in `<DataDirectory>/cache`. The state the nodes share lies under the same
relative keys in either storage:

| Key | Content |
| --- | --- |
| `cluster/leader.json` (Azure) or `leader/` (local) | The leader document and lease (15 s). |
| `eventlog/` | The EventLog; sealed objects of the `data` topic are kept for `DataEventLogRetention` (30 days by default; `null` keeps the whole history forever). |
| `events/data.layer2` | The Layer2 metadata of the events' types. |
| `db/main/` | The canonical database files. |
| `blobs/` | Content-addressed immutable binary blobs stored through `INodeBlobStore` (`blobs/{sha256[..2]}/{sha256}`). |
| `dataprotection/keys.xml` (Azure) or `keys/` (local) | The Data Protection key ring. |

A single node keeps the shared state in `<DataDirectory>/shared` and its key ring in `<DataDirectory>/keys`. On Azure,
replication's clients never retry, because BTDB reconciles ambiguous conditional writes itself, and the lease uses a
client of its own, so a slow upload cannot delay a renewal.

`INodeBlobStore` stores immutable binary payloads keyed by lowercase hex SHA-256 in the node's backing storage (`PutAsync`,
`PutVerifiedFileAsync`, `ExistsAsync`, `OpenReadAsync`), with `BlobHash.IsValid` and `BlobHash.SpoolAsync` for streaming
verification before storing. The application may also keep other objects beside these, under another prefix:
`NodeStorage.Container` is a client of the container with the SDK's ordinary retries (null on local storage) and
`NodeStorage.Directory` the shared directory (null on Azure). `Kind` and `Location` describe the storage without any
credential.

`NodeStorageReport.ReadAsync` lists what the storage holds: the database files with their types and states, the
EventLog's objects and the metadata blob. `ReadVersionsAsync` counts earlier and soft-deleted blob versions by prefix,
on Azure only. Their DTOs (`StorageReportDto`, `StorageVersionsDto`) are registered via `BTDBNodeJsonContext` and can be
exposed directly with `MapBTDBStorageEndpoints(prefix, allowWhenNotReady: true)` (returning a `RouteGroupBuilder` for
adding administrator authorization; pass `allowWhenNotReady: false` when that authorization reads from the database).

## Upgrades and restarts

Raise `ApplicationGeneration` with every change to persisted relations. Only a leader writes the schema: it calls
`InitializeRelations` with `Relations`, the generation and `Upgrade`, which moves data from an older generation when
adding relations, fields and indexes is not enough. Any other node starts the application once its restored history
holds the schema. A node of a newer generation therefore waits, not ready, takes over from the older leader by itself
and publishes the schema; its followers then restart to restore it. Older builds stop consuming at the first event
they cannot read, let running requests finish and restart, and can never lead again.

The node stops the host (`IHostApplicationLifetime.StopApplication`) when replication asks for a restart or the
application fails, and ends the process with exit code 75 when its local state must not be used again. Its
orchestrator starts it anew.

## Demo

[TodoDemo](../TodoDemo/README.md) is a complete application on this package: a todo list with events, a backend
action, live updates over Server-Sent Events, the storage report and a Solid 2.0 frontend, runnable as one node or as
a cluster over Azurite.
