using System.Diagnostics.Metrics;

namespace BTDB.Replication.Node;

/// <summary>Node-level operational metrics on the <see cref="BTDBNodeHosting.MeterName"/> meter.</summary>
internal sealed class NodeMetrics : IDisposable
{
    readonly Meter _meter;
    internal string InstanceId { get; } = Guid.NewGuid().ToString("N");

    public NodeMetrics(IMeterFactory factory, BTDBNode node)
    {
        _meter = factory.Create(new MeterOptions(BTDBNodeHosting.MeterName)
        {
            Tags =
            [
                new("btdb.node.instance", InstanceId),
                new("btdb.node.id", node.NodeId)
            ]
        });
        _meter.CreateObservableGauge("btdb.node.leader",
            () => node.Role == ReplicationNodeRole.Leader ? 1 : 0,
            description: "1 while this node is the replication leader, 0 otherwise.");
        _meter.CreateObservableGauge("btdb.node.ready",
            () => node.IsReady ? 1 : 0,
            description: "1 while this node is ready to serve requests, 0 otherwise.");
        _meter.CreateObservableCounter("btdb.node.events.applied",
            () => (long)(node.Publisher?.LastAppliedEventId ?? 0),
            description: "Last event ID applied to this node's database.");
    }

    public void Dispose() => _meter.Dispose();
}
