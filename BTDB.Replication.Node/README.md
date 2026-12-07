# BTDB.Replication.Node

A ready-made BTDB replication node for ASP.NET Core. One call registers a replicated ObjectDB driven by typed events,
backend actions, the EventLog, shared storage in local directories or one Azure Blob container, a shared Data
Protection key ring, a readiness check and a storage report:

```csharp
builder.AddBTDBNode(new BTDBNodeOptions
{
    ClusterId = "todo",
    ApplicationGeneration = 1,
    Relations = [typeof(ITodoTable)],
    Handlers = services => new EventDispatcher().Register(new TodoAddedHandler()),
    Cluster = builder.Configuration.GetSection("Cluster").Get<NodeClusterOptions>() // null: a single node
});
var app = builder.Build();
app.UseBTDBNode(); // in a cluster: the peer routes
```

Usage: [Doc/ReplicationNode.md](https://github.com/Bobris/BTDB/blob/master/Doc/ReplicationNode.md). A complete
application with a Solid frontend: [TodoDemo](https://github.com/Bobris/BTDB/tree/master/TodoDemo). Preview: tested
in process and with separate node processes over Azurite, not yet on live Azure.
