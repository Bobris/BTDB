using System.Diagnostics.Metrics;

namespace BTDB.Replication.Node;

/// <summary>Node-level operational metrics on the <see cref="BTDBNodeHosting.MeterName"/> meter.</summary>
internal sealed class NodeMetrics : IDisposable
{
    readonly Meter _meter;
    internal string InstanceId { get; } = Guid.NewGuid().ToString("N");

    public NodeMetrics(IMeterFactory factory, BTDBNode node, ReplicationStatus status)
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
        _meter.CreateObservableGauge("btdb.node.role",
            () => (int)node.Role,
            description: "Sampled ReplicationNodeRole enum value.");
        _meter.CreateObservableGauge("btdb.node.live_peers",
            () => node.Publisher?.Cluster.LiveNodeIds.Count ?? 0,
            description: "Live cluster nodes currently reported by presence.");
        _meter.CreateObservableGauge("btdb.node.events.applied",
            () => node.Publisher is { } publisher
                ? new Measurement<long>[] { new((long)publisher.LastAppliedEventId) }
                : [],
            description: "Last event ID applied to this node's database.");
        _meter.CreateObservableGauge("btdb.node.restore.duration",
            () => status.RestoreDuration is { } duration
                ? new Measurement<double>[] { new(duration.TotalSeconds) }
                : [],
            "s",
            "Duration of this node's completed restore, including retried attempts.");
        _meter.CreateObservableCounter("btdb.node.restore.attempts",
            () => status.RestoreAttempts,
            description: "Database restore attempts since this node started, including retries.");
        _meter.CreateObservableCounter("btdb.node.restore.failures",
            () => status.RestoreFailures,
            description: "Retryable database restore failures since this node started.");
        _meter.CreateObservableCounter("btdb.node.leader.sessions",
            () => status.LeaderSessions,
            description: "Leader sessions this node activated.");
        _meter.CreateObservableCounter("btdb.node.leader.lost_sessions",
            () => status.LostLeaderSessions,
            description: "Activated leader sessions that ended while this node kept running.");
        _meter.CreateObservableCounter("btdb.node.replication.failed_steps",
            () => status.FailedSteps,
            description: "Replication steps that failed with I/O or request timeout.");
    }

    public void Dispose() => _meter.Dispose();
}
