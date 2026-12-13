using System.Diagnostics.Metrics;

namespace BTDB.BackendActions;

/// <summary>
/// Instruments of meter <see cref="BackendActionsHost.MeterName"/>, one meter per host, tagged with
/// <c>btdb.node.instance</c> and <c>btdb.node.id</c>. Every node counts its worker's attempts; only the node whose
/// coordinator runs reports the queue gauges, so a sum across nodes is the cluster's.
/// </summary>
internal sealed class BackendActionsMetrics : IDisposable
{
    internal string InstanceId { get; }
    internal Meter Meter { get; }
    readonly Counter<long> _started;
    readonly Counter<long> _finished;
    readonly Histogram<double> _startDelay;
    readonly Histogram<double> _duration;
    readonly Counter<long> _exchangeFailures;
    readonly Counter<long> _coordinatorRejections;

    internal BackendActionsMetrics(string nodeId, Func<ActionsOverview?> overview,
        Func<MeterOptions, Meter>? createMeter = null, string? instanceId = null)
    {
        InstanceId = string.IsNullOrWhiteSpace(instanceId) ? Guid.NewGuid().ToString("N") : instanceId;
        var meterOptions = new MeterOptions(BackendActionsHost.MeterName)
        {
            Tags =
            [
                new("btdb.node.instance", InstanceId),
                new("btdb.node.id", nodeId)
            ]
        };
        Meter = createMeter != null ? createMeter(meterOptions) : new(meterOptions);
        _started = Meter.CreateCounter<long>("btdb.backend_actions.attempts.started", description:
            "Attempts this node's worker started.");
        _finished = Meter.CreateCounter<long>("btdb.backend_actions.attempts.finished", description:
            "Attempts this node's worker finished, by outcome kind.");
        _startDelay = Meter.CreateHistogram<double>("btdb.backend_actions.start_delay", "s",
            "From queueing to the start of the first attempt.");
        _duration = Meter.CreateHistogram<double>("btdb.backend_actions.attempt.duration", "s",
            "Execution time of finished attempts.");
        _exchangeFailures = Meter.CreateCounter<long>("btdb.backend_actions.exchange.failures", description:
            "Worker exchanges with the leader that failed.");
        _coordinatorRejections = Meter.CreateCounter<long>("btdb.backend_actions.coordinator.rejected_events",
            description: "Events of the coordinator whose consume failed, so it published them again later or not at all.");
        Meter.CreateObservableGauge("btdb.backend_actions.waiting",
            () => Measure(overview(), o => o.Priorities.Sum(p => p.Waiting)), description: "Actions waiting to start.");
        Meter.CreateObservableGauge("btdb.backend_actions.running",
            () => Measure(overview(), o => o.Priorities.Sum(p => p.Running)), description: "Actions held by a worker.");
        Meter.CreateObservableGauge("btdb.backend_actions.workers",
            () => Measure(overview(), o => o.Workers.Count), description: "Workers known to the coordinator.");
    }

    static IEnumerable<Measurement<int>> Measure(ActionsOverview? overview, Func<ActionsOverview, int> value) =>
        overview == null ? [] : [new(value(overview))];

    internal void Started(ulong attempt, TimeSpan sinceQueued)
    {
        _started.Add(1);
        if (attempt == 1) _startDelay.Record(Math.Max(0, sinceQueued.TotalSeconds));
    }

    internal void Finished(ActionOutcomeKind kind, TimeSpan duration)
    {
        _finished.Add(1, new KeyValuePair<string, object?>("kind", kind.ToString()));
        _duration.Record(duration.TotalSeconds);
    }

    internal void ExchangeFailed() => _exchangeFailures.Add(1);

    internal void CoordinatorEventRejected() => _coordinatorRejections.Add(1);

    public void Dispose() => Meter.Dispose();
}
