using System.Diagnostics.Metrics;
using System.Text.Json;
using BTDB.ODBLayer;
using BTDB.Replication.EventSourcing;

namespace BTDB.BackendActions;

public sealed class BackendActionsOptions
{
    /// <summary>This node's stable identity across restarts; a new worker session from the same node ends the previous
    /// process's attempts at once. By default the publisher's <c>EventPublisherOptions.Cluster</c> node ID, the
    /// replication node's; a value set here must equal it when that cluster is configured.</summary>
    public string? NodeId { get; set; }
    /// <summary>CPU units this node's worker offers; 100 is one core.</summary>
    public int WorkerCpu { get; set; } = Environment.ProcessorCount * 100;
    /// <summary>False runs no worker on this node; it still coordinates while it leads.</summary>
    public bool RunWorker { get; set; } = true;
    /// <summary>This node's application generation. The coordinator starts nothing new on a worker of an older
    /// generation, so during a rolling upgrade new actions run only on upgraded nodes; attempts an older worker already
    /// runs finish normally. By default <c>ReplicationNodeOptions.ApplicationGeneration</c>, read from the node's
    /// <c>ReplicationLeadership</c>; a value set here must equal it.</summary>
    public ulong? ApplicationGeneration { get; set; }
    public ActionPlannerOptions Planner { get; set; } = new();
    /// <summary>How long the coordinator holds a worker's exchange without news; well below the worker timeout.</summary>
    public TimeSpan PollTimeout { get; set; } = TimeSpan.FromSeconds(10);
    /// <summary>How long a worker waits for the leader beyond the poll timeout, and between failed exchanges.</summary>
    public TimeSpan RetryDelay { get; set; } = TimeSpan.FromSeconds(1);
    /// <summary>How often the coordinator queues delayed actions that became due.</summary>
    public TimeSpan DelayedInterval { get; set; } = TimeSpan.FromSeconds(10);
    /// <summary>How often the coordinator checks schedules for passed occurrences.</summary>
    public TimeSpan ScheduleInterval { get; set; } = TimeSpan.FromSeconds(5);
    /// <summary>The longest the coordinator waits before rechecking leases without any change.</summary>
    public TimeSpan PlanInterval { get; set; } = TimeSpan.FromSeconds(1);
    /// <summary>Wall clock for due delayed actions, the same as the publisher's, and monotonic time for leases.</summary>
    public TimeProvider TimeProvider { get; set; } = TimeProvider.System;
    /// <summary>Factory creating the host's <see cref="Meter"/> (for example <c>IMeterFactory.Create</c>); null uses
    /// <c>new Meter(options)</c>.</summary>
    public Func<MeterOptions, Meter>? CreateMeter { get; set; }
    /// <summary>Tag value for <c>btdb.node.instance</c> on the host's meter; null generates a new GUID.</summary>
    public string? MeterInstanceId { get; set; }
}

/// <summary>
/// One leader session's scheduler. It publishes <see cref="CoordinatorActivated"/> and loads the actions only after that
/// barrier is applied, then keeps its planner in sync with committed rows through <see cref="ActionChanges"/>, records
/// the starts it plans in one <see cref="ActionsStarted"/> per round and answers worker exchanges with the commands the
/// planner derives from their reports.
/// </summary>
internal sealed class ActionCoordinator(BackendActions actions, EventPublisher publisher, BackendActionsOptions options,
    ulong generation, BackendActionsMetrics? metrics = null)
{
    /// <summary>Most delayed actions one <see cref="DelayedActionsDue"/> queues.</summary>
    internal const int DueBatch = 1000;
    /// <summary>Most batches of due actions one pass queues before the coordinator plans again.</summary>
    internal const int DueBatchesPerPass = 10;

    readonly object _lock = new();
    readonly ActionPlanner _planner = new(options.Planner, generation);
    readonly TimeProvider _time = options.TimeProvider;
    readonly long _started = options.TimeProvider.GetTimestamp();
    /// <summary>Per worker session, the signal its held exchange waits for: only changes of the actions it holds,
    /// including new starts, give it new commands.</summary>
    readonly Dictionary<Guid, TaskCompletionSource> _workerWakes = new();
    TaskCompletionSource _loopWake = Signal();
    bool _ready, _closed;

    internal Guid Session { get; } = Guid.NewGuid();

    static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    TimeSpan Now => _time.GetElapsedTime(_started);

    internal async Task RunAsync(CancellationToken cancellation)
    {
        using var changes = actions.Changes.Subscribe();
        try
        {
            await publisher.PublishAsync(new CoordinatorActivated { Session = Session }, cancellation).ConfigureAwait(false);
            actions.Changes.Drain(); // the full load below covers every earlier change
            Load();
            lock (_lock) _ready = true;
            var nextDelayed = TimeSpan.Zero;
            var nextSchedule = TimeSpan.Zero;
            while (true)
            {
                cancellation.ThrowIfCancellationRequested();
                if (publisher.ConsumptionStopped is { } stopped)
                    throw new InvalidOperationException("The coordinator's node stopped consuming events.", stopped);
                Task wake;
                lock (_lock) wake = _loopWake.Task;
                var changed = actions.Changes.Next;
                Apply(actions.Changes.Drain());
                List<Abandonment> abandoned;
                List<Assignment> assignments;
                lock (_lock)
                {
                    if (_loopWake.Task.IsCompleted) _loopWake = Signal();
                    abandoned = _planner.Expire(Now);
                    assignments = _planner.Plan(Now);
                }
                // A rejected abandonment stays abandoned in this session rather than being published again and again;
                // the next coordinator session tries it again.
                foreach (var abandonment in abandoned)
                    await TryPublishAsync(new ActionFinished
                    {
                        TenantId = abandonment.Id.TenantId, ActionId = abandonment.Id.ActionId,
                        Attempt = abandonment.Attempt, Kind = abandonment.Kind,
                        Error = new() { Code = abandonment.Reason, Message = "The coordinator finished the action." }
                    }, cancellation).ConfigureAwait(false);
                if (assignments.Count != 0)
                    await publisher.PublishAsync(new ActionsStarted
                    {
                        Session = Session,
                        Actions = assignments.Select(a => new StartedAction
                        {
                            TenantId = a.Id.TenantId, ActionId = a.Id.ActionId, Attempt = a.Attempt,
                            WorkerSession = a.Worker, WorkerNode = a.Node
                        }).ToList()
                    }, cancellation).ConfigureAwait(false);
                if (Now >= nextDelayed)
                {
                    nextDelayed = Now + options.DelayedInterval;
                    if (await QueueDueAsync(cancellation).ConfigureAwait(false)) nextDelayed = Now;
                }
                if (Now >= nextSchedule)
                {
                    nextSchedule = Now + options.ScheduleInterval;
                    await StartSchedulesAsync(cancellation).ConfigureAwait(false);
                }
                if (abandoned.Count != 0 || assignments.Count != 0) continue; // their changes arrive promptly
                using var tick = CancellationTokenSource.CreateLinkedTokenSource(cancellation);
                await Task.WhenAny(changed, wake, Task.Delay(options.PlanInterval, _time, tick.Token)).ConfigureAwait(false);
                tick.Cancel(); // frees the timer when a change came first
            }
        }
        finally
        {
            lock (_lock)
            {
                _closed = true;
                foreach (var wake in _workerWakes.Values) wake.TrySetResult();
                _workerWakes.Clear();
            }
        }
    }

    void Load()
    {
        using var query = publisher.StartQuery();
        var now = Now;
        lock (_lock)
        {
            LoadState();
            foreach (var row in Ambient.Relation<IQueuedActions>())
                _planner.Update(new(row.TenantId, row.ActionId), row, actions.TypeOf(row.Name), now);
        }
    }

    // Inside a query, under the lock. A later CoordinatorActivated, for example a previous leader's that landed late,
    // rejects every start of this session, so it ends and the next one activates again.
    void LoadState()
    {
        var state = Ambient.Relation<IBackendActionsStates>().FindByIdOrDefault(0);
        if (state?.CoordinatorSession != Session)
            throw new InvalidOperationException("Another backend action coordinator was activated.");
        _planner.Suspended = new HashSet<string>(state.Suspended, StringComparer.Ordinal);
        _planner.SuspendedTenants = new HashSet<ulong>(state.SuspendedTenants);
    }

    void Apply(HashSet<QualifiedActionId> changed)
    {
        if (changed.Count == 0) return;
        var affected = new HashSet<Guid>();
        var everyone = false;
        using (publisher.StartQuery())
        {
            var queued = Ambient.Relation<IQueuedActions>();
            var now = Now;
            lock (_lock)
                foreach (var id in changed)
                {
                    if (id == ActionChanges.Settings)
                    {
                        LoadState();
                        everyone = true;
                        continue;
                    }
                    if (_planner.Holder(id) is { } before) affected.Add(before);
                    var row = queued.FindByIdOrDefault(id.TenantId, id.ActionId);
                    _planner.Update(id, row, row == null ? null : actions.TypeOf(row.Name), now);
                    if (_planner.Holder(id) is { } after) affected.Add(after);
                }
        }
        WakeWorkers(everyone ? null : affected);
    }

    // Queues due delayed actions a batch at a time, each read after the previous one was queued, so memory does not
    // grow with the due backlog and the coordinator plans between passes. True when more may be due: the loop then
    // comes back at once instead of after the interval. A rejected action is skipped for the rest of the pass.
    async Task<bool> QueueDueAsync(CancellationToken cancellation)
    {
        var now = _time.GetUtcNow().UtcDateTime;
        var rejected = new HashSet<(ulong TenantId, ulong ActionId)>();
        for (var pass = 0; pass < DueBatchesPerPass; pass++)
        {
            ActionKey[] batch;
            using (publisher.StartQuery())
                batch = Ambient.Relation<IDelayedActions>().ListByStartAt(new(EnumerationOrder.Ascending,
                        DateTime.MinValue, KeyProposition.Included, now, KeyProposition.Included))
                    .Where(d => !rejected.Contains((d.TenantId, d.ActionId))).Take(DueBatch)
                    .Select(d => new ActionKey { TenantId = d.TenantId, ActionId = d.ActionId }).ToArray();
            if (batch.Length == 0) return false;
            if (!await TryPublishAsync(new DelayedActionsDue { Actions = [.. batch] }, cancellation).ConfigureAwait(false))
            {
                // One action the consume cannot queue must not hold back the rest of its batch.
                if (batch.Length == 1) rejected.Add((batch[0].TenantId, batch[0].ActionId));
                else
                    foreach (var key in batch)
                        if (!await TryPublishAsync(new DelayedActionsDue { Actions = [key] }, cancellation)
                                .ConfigureAwait(false))
                            rejected.Add((key.TenantId, key.ActionId));
            }
            if (batch.Length < DueBatch) return false;
        }
        return true;
    }

    // Each passed occurrence starts once: the consume accepts only a start from the last run it read.
    async Task StartSchedulesAsync(CancellationToken cancellation)
    {
        var now = _time.GetUtcNow().UtcDateTime;
        var starts = new List<ScheduledActionStarted>();
        using (publisher.StartQuery())
        {
            var runs = Ambient.Relation<IScheduledActionRuns>();
            foreach (var type in actions.Types)
            {
                if (type.Schedule is not { } schedule) continue;
                var latest = schedule.LatestOccurrence(now);
                var run = runs.FindByIdOrDefault(type.Name);
                if (run != null && latest <= run.LastRun) continue;
                starts.Add(new()
                {
                    Name = type.Name, ExpectedLastRun = run?.LastRun ?? default, NewLastRun = latest,
                    Start = run != null && (type.Gate?.CanStartScheduled(now) ?? true)
                });
            }
        }
        foreach (var start in starts) await TryPublishAsync(start, cancellation).ConfigureAwait(false);
    }

    // A consume that fails the same way on every replica rejects only its own event. The coordinator goes on, and the
    // next interval tries again, instead of ending the session and starting over with a new load and protections.
    // Fatal failures, cancellation and a publisher that stopped or consumes nothing more still end the session.
    async Task<bool> TryPublishAsync(PureEvent ev, CancellationToken cancellation)
    {
        try
        {
            await publisher.PublishAsync(ev, cancellation).ConfigureAwait(false);
            return true;
        }
        catch (Exception error) when (!cancellation.IsCancellationRequested && publisher.ConsumptionStopped == null &&
                                      !EventPublisherOptions.DefaultIsFatalConsumeException(error))
        {
            metrics?.CoordinatorEventRejected();
            return false;
        }
    }

    internal ActionsOverview Overview()
    {
        lock (_lock)
        {
            var now = Now;
            return new(Session,
                _planner.Workers.Values.OrderBy(w => w.NodeId, StringComparer.Ordinal).Select(w => new WorkerOverview(
                    w.Session, w.NodeId, w.Generation, w.Capacity, w.Used, w.Ready, now - w.LastExchange,
                    w.Actions.Count, w.ReservedFor)).ToList(),
                _planner.PriorityCounts(),
                _planner.Suspended.Order(StringComparer.Ordinal).ToList(), _planner.SuspendedTenants.Order().ToList());
        }
    }

    // Wakes the held exchanges of these workers, or of all of them, so they answer with their new commands.
    void WakeWorkers(IReadOnlyCollection<Guid>? sessions)
    {
        List<TaskCompletionSource> woken;
        lock (_lock)
        {
            if (sessions == null)
            {
                woken = _workerWakes.Values.ToList();
                _workerWakes.Clear();
            }
            else
            {
                woken = new();
                foreach (var session in sessions)
                    if (_workerWakes.Remove(session, out var wake)) woken.Add(wake);
            }
        }
        foreach (var wake in woken) wake.TrySetResult();
    }

    /// <summary>A worker's long poll: answers at once with commands or acknowledgements, otherwise when the planner
    /// has news for it or after the poll timeout.</summary>
    internal async ValueTask<ReadOnlyMemory<byte>> ExchangeAsync(ReadOnlyMemory<byte> bytes, CancellationToken cancellation)
    {
        ExchangeRequest request;
        try { request = ExchangeJson.DecodeRequest(bytes); }
        catch (JsonException error) { throw new IOException("Invalid backend action exchange.", error); }
        var running = request.Running.Select(a => a.ToAttempt()).ToList();
        var finished = request.Finished.Select(a => a.ToAttempt()).ToList();
        var lost = request.Lost.Select(a => a.ToAttempt()).ToList();
        var deadline = Now + options.PollTimeout;
        var response = new ExchangeResponse
        {
            CoordinatorSession = Session, Acknowledged = [.. request.Finished, .. request.Lost]
        };
        using var poll = CancellationTokenSource.CreateLinkedTokenSource(cancellation);
        Task? timeout = null; // one timer per poll, however often the worker is woken
        TaskCompletionSource? waiting = null;
        try
        {
            while (true)
            {
                Task wake;
                lock (_lock)
                {
                    if (_closed || !_ready) throw new IOException("The backend action coordinator is not running.");
                    var commands = _planner.Exchange(request.WorkerSession, request.NodeId, request.Cpu,
                        request.Generation, !request.Draining, running, finished, Now, lost);
                    finished = [];
                    lost = [];
                    response.Commands = commands.Select(c => new CommandMessage
                    {
                        Kind = c.Kind, TenantId = c.Id.TenantId, ActionId = c.Id.ActionId, Attempt = c.Attempt,
                        StartEventId = c.StartEventId
                    }).ToList();
                    if (!_workerWakes.TryGetValue(request.WorkerSession, out waiting))
                        _workerWakes.Add(request.WorkerSession, waiting = Signal());
                    wake = waiting.Task;
                    if (!_planner.Settled) _loopWake.TrySetResult(); // a new or freed worker may take actions
                }
                var remaining = deadline - Now;
                if (response.Commands.Count != 0 || response.Acknowledged.Count != 0 || request.Draining ||
                    remaining <= TimeSpan.Zero || timeout is { IsCompleted: true })
                    return ExchangeJson.Encode(response);
                timeout ??= Task.Delay(remaining, _time, poll.Token);
                await Task.WhenAny(wake, timeout).ConfigureAwait(false);
                cancellation.ThrowIfCancellationRequested();
            }
        }
        finally
        {
            poll.Cancel();
            lock (_lock) // a session that stops polling leaves no signal behind
                if (waiting != null && _workerWakes.TryGetValue(request.WorkerSession, out var current) &&
                    current == waiting)
                    _workerWakes.Remove(request.WorkerSession);
        }
    }
}
