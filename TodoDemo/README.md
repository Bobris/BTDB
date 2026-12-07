# TodoDemo

A todo list on [BTDB.Replication.Node](../Doc/ReplicationNode.md), with a [Solid 2.0](https://www.solidjs.com)
frontend. Every change is a typed event in the EventLog; every node consumes it into its own replicated ObjectDB and
tells its open pages over Server-Sent Events. "Clear completed" is a backend action: the leader gives it to some node's
worker, and its outcome removes the done todos on every node.

You need the .NET 10 SDK and Node.js 20.19 or 22.12 or newer. A cluster also needs
[Azurite](https://github.com/Azure/Azurite) (`npm install -g azurite`).

## One node

Build the frontend once, then run the server from the repository root:

```sh
npm install --prefix TodoDemo/web
npm run build --prefix TodoDemo/web
dotnet run --project TodoDemo
```

Open http://localhost:5100. The node keeps its database, EventLog and keys in `TodoDemo/data`; delete it to start
over.

To work on the frontend, keep the server running and start Vite, which reloads on every change and passes `/api` to
the server (set `TODO_SERVER` to use another one):

```sh
npm run dev --prefix TodoDemo/web
```

Open http://localhost:5173. Development mode also reports Solid's warnings in the browser console.

## A cluster of two nodes

Start Azurite, then each node in its own terminal, all from the repository root:

```sh
azurite-blob --location TodoDemo/data/azurite --silent
```

```sh
dotnet run --project TodoDemo -- --urls http://localhost:5101 --Todo:DataDirectory data/node-1 --Todo:Cluster:NodeId node-1 --Todo:Cluster:PeerUrl http://127.0.0.1:5101 --Todo:Cluster:PeerKey dev-peer-key --Todo:Cluster:Azure:ConnectionString UseDevelopmentStorage=true
```

```sh
dotnet run --project TodoDemo -- --urls http://localhost:5102 --Todo:DataDirectory data/node-2 --Todo:Cluster:NodeId node-2 --Todo:Cluster:PeerUrl http://127.0.0.1:5102 --Todo:Cluster:PeerKey dev-peer-key --Todo:Cluster:Azure:ConnectionString UseDevelopmentStorage=true
```

Open http://localhost:5101 and http://localhost:5102 side by side. The header shows which node served the page and its
role. Things to try:

- Add a todo on the follower: the follower publishes the event through the leader, and both pages show it.
- Complete some todos and click "Clear completed" on either node. The cleanup line names the node whose worker ran it.
- Stop the leader. After its lease runs out (about 15 seconds) the follower takes over. Add a todo there, start the
  stopped node again, and it rejoins as a follower that already has it.
- Open "Replicated storage" to see the database files and EventLog objects in the `todo` container.

## The code

- `Todos.cs`: the relations, the events and their handlers, and the `ClearCompleted` backend action. Handlers validate
  on the publishing node and consume on every node; `TodoSignals` tells the open pages after a consumed batch commits.
- `TodoEndpoints.cs`: the REST API, the event stream (`/api/events`), the node's role and the storage report.
- `Program.cs`: `AddBTDBNode`, `UseBTDBNode`, the health checks and the built frontend.
- `web/src/App.tsx`: the list as a Solid 2.0 `createOptimisticStore` over `GET /api/todos`. Each change is an
  `action` that writes optimistically, waits for the server and refreshes the list, so the page shows the change at
  once and the server's version when it arrives. The new-todo field is uncontrolled: a signal written while an action
  runs would be held until the action settles.
- `web/src/StoragePanel.tsx`: the storage report, read with an async `createMemo` under `Loading` and `Errored`.
