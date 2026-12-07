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
builder.Services.AddSingleton<ClearCompletedHandler>(); // backend action handlers come from the container
builder.AddBTDBNode(new BTDBNodeOptions
{
    ClusterId = "todo",
    ApplicationGeneration = 1,
    Relations = [typeof(ITodoTable)],
    Handlers = services => new EventDispatcher()
        .Register(new TodoAddedHandler())
        .Register(new TodoRemovedHandler()),
    Cluster = builder.Configuration.GetSection("Cluster").Get<NodeClusterOptions>()
});
var app = builder.Build();
app.UseBTDBNode();
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = check => check.Tags.Contains("ready") });
app.MapPost("/api/todos", async (NewTodo todo, BTDBNode node, CancellationToken cancellation) =>
{
    var publisher = await node.Ready.WaitAsync(cancellation);
    using (publisher.StartQuery())
        return await Ambient.PublishAndWaitEventAsync(new TodoAdded { Title = todo.Title }, cancellation);
});
app.Run();
```

Without `Cluster` the node needs no peers and no HTTP routes of its own: it keeps everything in `DataDirectory`
(`data` under the content root by default) and leads at once. `AddBTDBNode` works with any `IHostApplicationBuilder`,
so a worker without a web server can host a single node too.

`Handlers` is called once, when the application starts, with the host's service provider. It returns the application's
dispatcher; the node adds the handlers of `BackendActions` to it. `BackendActions` registers every generated action
handler, resolved from the container, unless the application registered its own `BackendActions` singleton before
`AddBTDBNode`. `BackendActions.RelationTypes` are added to `Relations` when missing.

### Serving requests

`BTDBNode.Ready` completes with the running `EventPublisher` once the startup replay is visible; until then, and while a
node of a newer generation takes over, requests wait on it. `Publisher` is the same publisher, or null before that. Use
`publisher.StartQuery()` for reads and `Ambient.PublishAndWaitEventAsync` for writes, as in
[typed event publishing](ReplicationEventSourcing.md). Enqueue backend actions with
`BackendActions.EnqueueAsync` inside a query scope, or with `Enqueue` inside a handler's `Consume`.

`NodeId`, `Role` (`Restoring`, `Follower`, `Activating`, `Leader`, ...) and `Canonical` describe the node.

## What it registers

| Part | Registration |
| --- | --- |
| Replication | `AddBTDBReplicationSingleNode`, or `AddBTDBReplication` in a cluster: a 100 ms poll, a 250 ms lease retry, 2 s requests, 1 s confirmation, 1000 ppm clock drift and a 250 ms safety margin. |
| EventLog | `AddBTDBEventLogSingleNode`, or `AddBTDBEventLog(PeerUrl, PeerKey)` in a cluster, with `BTDBNodeOptions.EventLog`. |
| The node | `BTDBNode` as `IReplicationNodeHost` and as a hosted service, registered after replication so it stops first. |
| Backend actions | `BackendActions` and a hosted `BackendActionsHost`: a 10 s worker timeout, a 15 s lease, a 3 s poll and 100 CPU units per core (at least 1000); `ConfigureActions` adjusts them. |
| Readiness | The health check `btdb-node`, tagged `ready`, healthy once the event publisher runs. |
| Storage | `NodeStorage` and `NodeStorageReport`. |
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

`UseBTDBNode()` maps the peer routes under `/_btdb` (replication and the EventLog). Nodes call each other directly, so
it answers 404 to any request for them that came through a reverse proxy, recognised by `X-Forwarded-For`, which a
proxy always adds and a client cannot remove. Pass the application's own peer-only prefixes too, such as
`app.UseBTDBNode("/internal")`. The peer key stays the actual authentication. Call it before `UseForwardedHeaders`,
which consumes that header. On a single node it does nothing.

`AddBTDBNode` rejects a cluster without `NodeId`, `PeerUrl` and `PeerKey`, Azure options with both or neither way to
connect, a cluster without `Azure` or `SharedDirectory`, and a second node in one host.

## Storage

Every node keeps its own cache of the database in `<DataDirectory>/cache`. The state the nodes share lies under the same
relative keys in either storage:

| Key | Content |
| --- | --- |
| `cluster/leader.json` (Azure) or `leader/` (local) | The leader document and lease (15 s). |
| `eventlog/` | The EventLog; the `data` topic is kept forever, because the database is rebuilt from it. |
| `events/data.layer2` | The Layer2 metadata of the events' types. |
| `db/main/` | The canonical database files. |
| `dataprotection/keys.xml` (Azure) or `keys/` (local) | The Data Protection key ring. |

A single node keeps the shared state in `<DataDirectory>/shared` and its key ring in `<DataDirectory>/keys`. On Azure,
replication's clients never retry, because BTDB reconciles ambiguous conditional writes itself, and the lease uses a
client of its own, so a slow upload cannot delay a renewal.

The application may keep its own objects beside these, under another prefix: `NodeStorage.Container` is a client of
the container with the SDK's ordinary retries (null on local storage) and `NodeStorage.Directory` the shared
directory (null on Azure). `Kind` and `Location` describe the storage without any credential.

`NodeStorageReport.ReadAsync` lists what the storage holds: the database files with their types and states, the
EventLog's objects and the metadata blob. `ReadVersionsAsync` counts earlier and soft-deleted blob versions by prefix,
on Azure only. Their DTOs (`StorageReportDto`, `StorageVersionsDto`) are ready to return from an endpoint that only
administrators may call.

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
