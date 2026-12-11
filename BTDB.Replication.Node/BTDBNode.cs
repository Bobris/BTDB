using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using BTDB.BackendActions;
using BTDB.KVDBLayer;
using BTDB.ODBLayer;
using BTDB.Replication.EventLog;
using BTDB.Replication.EventSourcing;
using BTDB.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BTDB.Replication.Node;

/// <summary>
/// The application's replicated database <see cref="Database"/>: restored (or created empty) from canonical storage, then
/// driven by one <see cref="EventPublisher"/> over the EventLog topic <see cref="DataTopic"/>, whose event types are in the
/// versioned blob of <see cref="NodeStorage.EventMetadata"/>. Every node runs that application and consumes every event
/// into its own database; the leader also publishes it. Only the leader writes this build's schema and application
/// generation; any other node starts the application once its restored history holds them. A node of a newer generation
/// therefore waits, not ready, takes over from the older leader by itself and publishes them, and its followers then
/// restart to restore them. Once detached, an older build stops consuming at the first event it cannot read, lets
/// running requests finish and restarts (<see cref="EventDetachmentOptions"/>).
/// </summary>
public sealed class BTDBNode : IReplicationNodeHost, IHostedService, IEventPublisher, IAsyncDisposable
{
    public const string Database = "main";
    public const string DataTopic = "data";
    internal static readonly TrlSuccessor Genesis = new("1.trl", 1);

    readonly NodeSettings _settings;
    readonly IServiceProvider _services;
    readonly ReplicationStatus _status;
    readonly TimeProvider _time;
    readonly ILogger<BTDBNode> _logger;
    readonly IHostApplicationLifetime _lifetime;
    readonly OnDiskReplicationFileStorage _cache;
    readonly TransactionLogCapture _capture = new();
    readonly SemaphoreSlim _schema = new(1);
    readonly Lock _progressLock = new();
    readonly CancellationTokenSource _stopping = new();
    readonly TaskCompletionSource<EventPublisher> _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    readonly ConcurrentDictionary<Type, object> _lateHandlers = new();
    ReplicationFileSet? _files;
    BTreeKeyValueDB? _db;
    ObjectDB? _objects;
    LeaderTrlProgress? _progress;
    EventPublisher? _publisher;
    Task? _application;
    int _started, _checking, _actionsRegistered, _initialized;
    bool _schemaReady;

    internal BTDBNode(NodeSettings settings, IServiceProvider services, ReplicationStatus status, TimeProvider time,
        ILogger<BTDBNode> logger, IHostApplicationLifetime lifetime)
    {
        _settings = settings;
        _services = services;
        _status = status;
        _time = time;
        _logger = logger;
        _lifetime = lifetime;
        _cache = new(settings.CacheDirectory, settings.FlushToDisk);
        Canonical = settings.Canonical;
    }

    /// <summary>The database's canonical storage, owned and disposed by this node.</summary>
    public IBindableReplicationStorage Canonical { get; }

    public string NodeId => _settings.NodeId;

    /// <summary>This node's peer endpoint (<see cref="BTDBNodeHosting.SingleNode"/> on a single node).</summary>
    public string Endpoint => _settings.Endpoint;

    /// <summary>This node's peer URL in a cluster, or null on a single node.</summary>
    public string? PeerUrl => _settings.IsCluster ? _settings.Endpoint : null;

    /// <summary>True when running as part of a cluster; false in single-node mode.</summary>
    public bool IsCluster => _settings.IsCluster;

    public ReplicationNodeRole Role => _status.Current.Role;

    /// <summary>The running publisher; completes once startup replay is visible and <see cref="IsReady"/> has become
    /// true (so the node serves requests without 503).</summary>
    public Task<EventPublisher> Ready => _ready.Task;

    /// <summary>The running publisher, null until startup replay finishes.</summary>
    public EventPublisher? Publisher => Volatile.Read(ref _publisher);

    /// <summary>True once startup replay, replication readiness and all <see cref="IBTDBNodeInitializer"/>s have
    /// completed and the node is currently ready (not restoring, activating, detached, restarting or stopping). HTTP
    /// requests that need the database answer 503 while false.</summary>
    public bool IsReady => Volatile.Read(ref _initialized) != 0 &&
                           Publisher is { Completion.IsCompleted: false } && _status.Current.Ready &&
                           !_stopping.IsCancellationRequested;

    /// <summary>Waits until <see cref="IsReady"/> is currently true (returns immediately if ready, or awaits startup
    /// and recovery after a transient non-ready state). Fails if startup fails or the node stops.</summary>
    public async Task<EventPublisher> WaitUntilReadyAsync(CancellationToken cancellation = default)
    {
        var publisher = await _ready.Task.WaitAsync(cancellation).ConfigureAwait(false);
        if (IsReady) return publisher;
        if (_stopping.IsCancellationRequested || publisher.Completion.IsCompleted)
        {
            if (publisher.Completion.IsFaulted) await publisher.Completion.ConfigureAwait(false);
            throw new InvalidOperationException("The BTDB node is no longer running.");
        }
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellation, _stopping.Token);
        var waitReady = _status.WaitForReadyAsync(linked.Token);
        if (!waitReady.IsCompleted)
        {
            var finished = await Task.WhenAny(waitReady, publisher.Completion).ConfigureAwait(false);
            if (ReferenceEquals(finished, publisher.Completion))
            {
                await linked.CancelAsync().ConfigureAwait(false);
                await publisher.Completion.ConfigureAwait(false);
                throw new InvalidOperationException("The BTDB node is no longer running.");
            }
        }
        try { await waitReady.ConfigureAwait(false); }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested && _stopping.IsCancellationRequested)
        {
            throw new InvalidOperationException("The BTDB node is no longer running.");
        }
        if (_stopping.IsCancellationRequested || publisher.Completion.IsCompleted)
            throw new InvalidOperationException("The BTDB node is no longer running.");
        return publisher;
    }

    /// <summary>Opens a query scope immediately once <see cref="Ready"/> completed, otherwise awaits <see cref="Ready"/>
    /// first and opens the scope in the caller's execution context. Zero-allocation fast path once started.</summary>
    public QueryScopeAwaitable StartQueryAsync(CancellationToken cancellation = default)
    {
        if (cancellation.IsCancellationRequested)
            return new(Task.FromCanceled<EventPublisher>(cancellation));
        if (_ready.Task.IsCompletedSuccessfully)
            return new(_ready.Task.Result);
        return new(Ready.WaitAsync(cancellation));
    }

    /// <summary>Opens a query scope when <see cref="IsReady"/> is true; returns false while the node is not ready.</summary>
    public bool TryStartQuery(out Ambient.Scope scope)
    {
        if (IsReady && Publisher is { } publisher)
        {
            scope = publisher.StartQuery();
            return true;
        }
        scope = default;
        return false;
    }

    /// <summary>Publishes with the node's publisher, awaiting <see cref="Ready"/> first while the node is starting.</summary>
    public ValueTask PublishAsync(PureEvent ev, CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(ev);
        return _ready.Task.IsCompletedSuccessfully
            ? _ready.Task.Result.PublishAsync(ev, cancellation)
            : PublishWhenReadyAsync(ev, cancellation);
    }

    async ValueTask PublishWhenReadyAsync(PureEvent ev, CancellationToken cancellation)
    {
        var publisher = await Ready.WaitAsync(cancellation).ConfigureAwait(false);
        await publisher.PublishAsync(ev, cancellation).ConfigureAwait(false);
    }

    /// <summary>Publishes with the node's publisher and returns the consume's result, awaiting <see cref="Ready"/> first
    /// while the node is starting.</summary>
    public Task<TResult> PublishAndWaitAsync<TResult>(EventWithResult<TResult> ev,
        CancellationToken cancellation = default) where TResult : class
    {
        ArgumentNullException.ThrowIfNull(ev);
        return _ready.Task.IsCompletedSuccessfully
            ? _ready.Task.Result.PublishAndWaitAsync(ev, cancellation)
            : PublishAndWaitWhenReadyAsync(ev, cancellation);
    }

    async Task<TResult> PublishAndWaitWhenReadyAsync<TResult>(EventWithResult<TResult> ev,
        CancellationToken cancellation) where TResult : class
    {
        var publisher = await Ready.WaitAsync(cancellation).ConfigureAwait(false);
        return await publisher.PublishAndWaitAsync(ev, cancellation).ConfigureAwait(false);
    }

    /// <summary>Completes once this node's database made <paramref name="eventId"/> visible, awaiting
    /// <see cref="Ready"/> first while the node is starting.</summary>
    public Task WaitForAppliedAsync(ulong eventId, CancellationToken cancellation = default) =>
        _ready.Task.IsCompletedSuccessfully
            ? _ready.Task.Result.WaitForAppliedAsync(eventId, cancellation)
            : WaitForAppliedWhenReadyAsync(eventId, cancellation);

    async Task WaitForAppliedWhenReadyAsync(ulong eventId, CancellationToken cancellation)
    {
        var publisher = await Ready.WaitAsync(cancellation).ConfigureAwait(false);
        await publisher.WaitForAppliedAsync(eventId, cancellation).ConfigureAwait(false);
    }

    /// <summary>Waits until this node is ready, then runs <paramref name="action"/> once per activated local leader
    /// session until <paramref name="cancellation"/> is cancelled or the node stops. Cancels the callback's token on
    /// fencing, lease expiry, handoff or shutdown. Normal callback completion waits for the next leader session;
    /// callback failure faults the returned task.</summary>
    public async Task RunWhileLeaderAsync(Func<EventPublisher, CancellationToken, Task> action,
        CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(action);
        EventPublisher publisher;
        try { publisher = await Ready.WaitAsync(cancellation).ConfigureAwait(false); }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested && _stopping.IsCancellationRequested)
        {
            return;
        }
        var leadership = _services.GetRequiredService<ReplicationLeadership>();
        await leadership.RunWhileLeaderAsync(leader => action(publisher, leader), cancellation).ConfigureAwait(false);
    }

    /// <summary>Snapshot of this node's role, readiness, applied event cursor and cluster membership. Performs no I/O
    /// and works even while the node is starting or not ready.</summary>
    public NodeClusterStatusDto GetClusterStatus()
    {
        if (Publisher is { } publisher)
        {
            var cluster = publisher.Cluster;
            return new(NodeId, Role.ToString(), IsReady, cluster.LeaderNodeId, [.. cluster.LiveNodeIds],
                cluster.Settling, publisher.LastAppliedEventId);
        }
        return new(NodeId, Role.ToString(), IsReady, null, [], true, 0);
    }

    public async ValueTask<IReadOnlyList<ActivationDatabase>> RestoreAsync(CancellationToken cancellation)
    {
        _objects?.Dispose();
        _objects = null;
        _db?.Dispose();
        _db = null;
        if (_files != null)
        {
            await _files.DisposeAsync();
            _files = null;
        }
        _files = await ReplicationFileSet.RestoreAsync(_cache, Canonical, Genesis, cancellation);
        var restored = _files.HasPublishedHistory;
        _db = await BTreeKeyValueDB.OpenAsync(new KeyValueDBOptions
        {
            FileCollection = _files, TransactionLogCapture = _capture, CompactorScheduler = null,
            Compression = new NoCompressionStrategy(), RequireExplicitTransactions = true,
            // Named, so a later default cannot change them: every node and every build must split TRLs identically.
            TransactionLogSizeStrategy = ReplicationTransactionLogSizeStrategy.Instance
        }, cancellation);
        _objects = new ObjectDB();
        _objects.Open(_db, false, new DBOptions().WithoutAutoRegistrationOfRelations());
        Actions().RegisterTypes(_objects);
        _schemaReady = false;
        _logger.LogInformation(restored ? "Restored database {Database}" : "Starting new database {Database}", Database);
        if (restored)
        {
            var position = _db.ReplicationRestoredPosition;
            using (var read = _db.StartReadOnlyTransaction())
                lock (_progressLock) _progress = new(read.GetCommitUlong(), position.FileId, position.Offset);
        }
        return [new(Database, _db, _capture, Canonical, Genesis, restored ? _db.ReplicationRestoredPosition : default,
            id => $"{id}.trl")];
    }

    public async ValueTask PrepareSchemaAsync(ActivationDatabase database, LeaseAuthority authority,
        CancellationToken cancellation)
    {
        if (!authority.IsValid) throw new IOException("Leader authority ended before schema preparation.");
        await EnsureSchemaAsync(true, cancellation);
        var end = _capture.Completed;
        if (end.FileId != 0 && Publisher == null)
            using (var read = _db!.StartReadOnlyTransaction())
                lock (_progressLock) _progress = new(read.GetCommitUlong(), end.FileId, end.Offset);
        StartApplication();
    }

    public ReplicationMaintenance? CreateMaintenance(ActivationDatabase database, CanonicalTrlPublisher publisher,
        LeaseAuthority authority)
    {
        var inventory = CanonicalTrlInventory.DiscoverAsync(Canonical, Genesis).AsTask().GetAwaiter().GetResult();
        return new(_db!, _files!, publisher, Canonical.Bind(inventory, authority), authority,
            _services.GetRequiredService<IReplicationScheduler>(), _settings.Checkpoints, _settings.DeletionDelay, _objects);
    }

    /// <summary>Registers this build's relations. Only a leader writes them, under its authority in
    /// <see cref="PrepareSchemaAsync"/>, and brings the database to this build's generation; any other node only checks
    /// that its history holds them, so its history never leaves the canonical one.</summary>
    async Task<bool> EnsureSchemaAsync(bool mayWrite, CancellationToken cancellation)
    {
        await _schema.WaitAsync(cancellation);
        try
        {
            if (_schemaReady) return true;
            var relations = ResolveRelations();
            if (mayWrite)
                await _objects!.InitializeRelations(relations, _settings.ApplicationGeneration, _settings.Upgrade);
            else if (!await _objects!.TryInitializeRelationsWithoutWriting(relations, _settings.ApplicationGeneration))
                return false;
            _schemaReady = true;
            return true;
        }
        finally { _schema.Release(); }
    }

    internal Type[] ResolveRelations()
    {
        var result = new List<Type>();
        var seen = new HashSet<Type>();
        void Add(Type type)
        {
            if (seen.Add(type)) result.Add(type);
        }

        if (_settings.Relations != null)
            foreach (var type in _settings.Relations)
                Add(type);

        if (_settings.RelationNamespaces != null)
        {
            if (_settings.RelationNamespaces.Length > 0)
                foreach (var type in ReflectionMetadata.FindRelationTypes(_settings.RelationNamespaces))
                    Add(type);
        }
        else if (_settings.Relations == null)
        {
            foreach (var type in ReflectionMetadata.FindRelationTypes())
                Add(type);
        }

        foreach (var type in BackendActions.BackendActions.RelationTypes)
            Add(type);
        return result.ToArray();
    }

    /// <summary>A restored node runs the application as soon as its history holds this build's schema: every node
    /// consumes the same events into its own database. Checked on every status report until then, one check at a time.</summary>
    async Task StartWithSchemaAsync()
    {
        if (Interlocked.Exchange(ref _checking, 1) != 0) return;
        try
        {
            if (await EnsureSchemaAsync(false, _stopping.Token)) StartApplication();
        }
        catch (OperationCanceledException) when (_stopping.IsCancellationRequested) { }
        catch (Exception error)
        {
            _logger.LogCritical(error, "Checking the schema failed; restarting the process");
            _lifetime.StopApplication();
        }
        finally { Volatile.Write(ref _checking, 0); }
    }

    void StartApplication()
    {
        if (Interlocked.Exchange(ref _started, 1) == 0) _application = RunApplicationAsync();
    }

    async Task RunApplicationAsync()
    {
        try
        {
            var actions = Actions();
            var dispatcher = _settings.Handlers != null
                ? _settings.Handlers(_services)
                : new EventDispatcher().RegisterGenerated(ResolveEventHandler);
            actions.RegisterEvents(dispatcher);
            var publisher = new EventPublisher(_objects!, _services.GetRequiredService<IEventLog>().GetTopic(DataTopic),
                _services.GetRequiredService<IVersionedBlob>(), dispatcher,
                new()
                {
                    Cluster = new EventCluster(_settings.NodeId, _services.GetRequiredService<ReplicationPresence>()),
                    // The host's clock is the events' clock, so a test can move both.
                    TimeProvider = _time,
                    // An older build stops consuming at the newer generation's first unreadable event, lets
                    // running requests finish and restarts; waits for later consumes end with a timeout.
                    Detachment = new EventDetachmentOptions(_services.GetRequiredService<ReplicationStatus>(), Database),
                    // Logged at once: a follower's native history then diverges and replication may restart the node
                    // before the publisher's own error surfaces.
                    OnUnreadableEvent = (eventId, error) => _logger.LogWarning(error,
                        "Event {EventId} cannot be read by this build; consumption stops before it: {Reason}", eventId, error.Message)
                },
                _capture);
            await publisher.StartAsync(_stopping.Token);
            Volatile.Write(ref _publisher, publisher);
            using (var readyCts = CancellationTokenSource.CreateLinkedTokenSource(_stopping.Token))
            {
                var waitReady = _status.WaitForReadyAsync(readyCts.Token);
                if (!waitReady.IsCompleted)
                {
                    var finished = await Task.WhenAny(waitReady, publisher.Completion);
                    if (ReferenceEquals(finished, publisher.Completion))
                        await readyCts.CancelAsync();
                }
                if (publisher.Completion.IsCompleted)
                {
                    await publisher.Completion;
                    _ready.TrySetCanceled();
                    return;
                }
                try { await waitReady; }
                catch (InvalidOperationException) when (_stopping.IsCancellationRequested ||
                                                        _lifetime.ApplicationStopping.IsCancellationRequested)
                {
                    _ready.TrySetCanceled();
                    return;
                }
            }
            foreach (var initializer in _services.GetServices<IBTDBNodeInitializer>())
                await initializer.InitializeAsync(this, publisher, _stopping.Token);
            if (publisher.Completion.IsCompleted)
            {
                await publisher.Completion;
                _ready.TrySetCanceled();
                return;
            }
            Volatile.Write(ref _initialized, 1);
            _ready.TrySetResult(publisher);
            _logger.LogInformation("Application started at event {EventId}", publisher.LastAppliedEventId);
            await publisher.Completion;
        }
        catch (OperationCanceledException) when (_stopping.IsCancellationRequested)
        {
            _ready.TrySetCanceled();
        }
        catch (EventConsumptionStoppedException stopped)
        {
            _logger.LogWarning(stopped, "A newer generation published event {EventId}, which this build cannot read; restarting the process",
                stopped.EventId);
            _ready.TrySetException(stopped);
            _lifetime.StopApplication();
        }
        catch (Exception error)
        {
            _logger.LogCritical(error, "The application stopped; restarting the process");
            _ready.TrySetException(error);
            _lifetime.StopApplication();
        }
    }

    /// <summary>The backend actions; the node's own get every generated handler the first time, resolved from the
    /// container once the instance exists, so a handler may depend on it.</summary>
    BackendActions.BackendActions Actions()
    {
        var actions = _services.GetRequiredService<BackendActions.BackendActions>();
        if (_settings.RegisterGeneratedActions && Interlocked.Exchange(ref _actionsRegistered, 1) == 0)
            actions.RegisterGenerated(ResolveActionHandler);
        return actions;
    }

    object ResolveEventHandler(Type type)
    {
        if (_services.GetService(type) is { } existing) return existing;
        if (GeneratedEventHandlers.All.FirstOrDefault(h => h.HandlerType == type)?.CreateFromServices is { } factory)
            return _lateHandlers.GetOrAdd(type, _ => factory(_services));
        return _services.GetRequiredService(type);
    }

    object ResolveActionHandler(Type type)
    {
        if (_services.GetService(type) is { } existing) return existing;
        if (GeneratedActions.All.FirstOrDefault(a => a.HandlerType == type)?.CreateFromServices is { } factory)
            return _lateHandlers.GetOrAdd(type, _ => factory(_services));
        return _services.GetRequiredService(type);
    }

    public LeaderCandidate CreateCandidate() => new(_settings.ClusterId, _settings.NodeId, Guid.NewGuid().ToString("N"),
        _settings.ApplicationGeneration, [Database], _settings.Endpoint, Guid.NewGuid().ToString("N"));

    public LeaderTrlProgress? GetProgress(string database)
    {
        if (Publisher?.Progress is { } progress) return progress;
        lock (_progressLock) return _progress;
    }

    public void RequestRestart(string reason)
    {
        _logger.LogWarning("Replication requested a restart: {Reason}", reason);
        _lifetime.StopApplication();
    }

    /// <summary>Ends the process at once with exit code 75 (EX_TEMPFAIL): its local state must not be used again, and
    /// its orchestrator starts it anew.</summary>
    public void RequestFatalRestart(string reason)
    {
        _logger.LogCritical("Replication requested a fatal restart: {Reason}", reason);
        Environment.Exit(75);
    }

    public void ReportStatus(ReplicationNodeRole role)
    {
        if (role is ReplicationNodeRole.Follower or ReplicationNodeRole.Activating or ReplicationNodeRole.Leader &&
            Volatile.Read(ref _started) == 0)
            _ = StartWithSchemaAsync();
    }

    public void DatabaseRemoved(string database) { }

    public ValueTask<ulong> CaptureInitializationCursorAsync(string database, CancellationToken cancellation) =>
        ValueTask.FromResult(0ul);

    public Task StartAsync(CancellationToken cancellation)
    {
        _ = _services.GetRequiredService<NodeMetrics>(); // instantiate node metrics with the hosted service
        return Task.CompletedTask;
    }

    /// <summary>Stops the application while the EventLog and replication still run. Registered as a hosted service
    /// after them, so it stops first: the container disposes singletons in reverse creation order, and this node is
    /// created before the EventLog it reads, so waiting for its disposal would read from disposed storage.</summary>
    public async Task StopAsync(CancellationToken cancellation)
    {
        await _stopping.CancelAsync();
        if (_publisher != null) await _publisher.DisposeAsync();
        if (_application != null)
            try { await _application; }
            catch (Exception) { /* logged by the application loop */ }
    }

    public async ValueTask DisposeAsync()
    {
        await StopAsync(CancellationToken.None);
        foreach (var handler in _lateHandlers.Values)
            if (handler is IAsyncDisposable asyncDisposable) await asyncDisposable.DisposeAsync();
            else if (handler is IDisposable disposable) disposable.Dispose();
        _lateHandlers.Clear();
        _objects?.Dispose();
        _db?.Dispose();
        if (_files != null) await _files.DisposeAsync();
        _cache.Dispose();
        if (Canonical is IDisposable canonical) canonical.Dispose();
    }
}

/// <summary>
/// Runs once on node startup after the event publisher has replayed history and replication is ready, before
/// <see cref="BTDBNode.IsReady"/> becomes true and <see cref="BTDBNode.Ready"/> completes. Use this for startup
/// bootstrap or cleanup events (for example seeding initial records or expiring stale connections of this node) that
/// must finish before HTTP requests or background services use the node. Use the supplied <c>publisher</c> directly
/// (do not await <see cref="BTDBNode.Ready"/> or <see cref="BTDBNode.WaitUntilReadyAsync"/> inside an initializer,
/// which would deadlock).
/// </summary>
public interface IBTDBNodeInitializer
{
    Task InitializeAsync(BTDBNode node, EventPublisher publisher, CancellationToken cancellation);
}

/// <summary>What <see cref="BTDBNodeHosting.AddBTDBNode"/> resolved from <see cref="BTDBNodeOptions"/>.</summary>
sealed record NodeSettings(string ClusterId, string NodeId, string Endpoint, bool IsCluster, ulong ApplicationGeneration,
    Type[]? Relations, string[]? RelationNamespaces, Action<IObjectDBTransaction, ulong> Upgrade,
    Func<IServiceProvider, EventDispatcher>? Handlers, string CacheDirectory, IBindableReplicationStorage Canonical,
    bool FlushToDisk, CheckpointPolicy Checkpoints, TimeSpan DeletionDelay, int? ActionWorkerCpu,
    Action<BackendActions.BackendActionsOptions>? ConfigureActions, bool RegisterGeneratedActions);

/// <summary>
/// Awaitable returned by <see cref="BTDBNode.StartQueryAsync"/>. Opens the <see cref="Ambient.Scope"/> inside the
/// caller's <see cref="ExecutionContext"/> when awaited so <see cref="AsyncLocal{T}"/> flows to the caller.
/// </summary>
public readonly struct QueryScopeAwaitable
{
    readonly EventPublisher? _publisher;
    readonly Task<EventPublisher>? _waiting;
    readonly bool _continueOnCapturedContext;

    internal QueryScopeAwaitable(EventPublisher publisher)
    {
        _publisher = publisher;
        _continueOnCapturedContext = true;
    }

    internal QueryScopeAwaitable(Task<EventPublisher> waiting, bool continueOnCapturedContext = true)
    {
        _waiting = waiting;
        _continueOnCapturedContext = continueOnCapturedContext;
    }

    public QueryScopeAwaitable ConfigureAwait(bool continueOnCapturedContext) =>
        _publisher != null ? this : new(_waiting!, continueOnCapturedContext);

    public Awaiter GetAwaiter() => new(_publisher, _waiting, _continueOnCapturedContext);

    public readonly struct Awaiter : ICriticalNotifyCompletion
    {
        readonly EventPublisher? _publisher;
        readonly ConfiguredTaskAwaitable<EventPublisher>.ConfiguredTaskAwaiter _inner;

        internal Awaiter(EventPublisher? publisher, Task<EventPublisher>? waiting, bool continueOnCapturedContext)
        {
            _publisher = publisher;
            _inner = waiting != null ? waiting.ConfigureAwait(continueOnCapturedContext).GetAwaiter() : default;
        }

        public bool IsCompleted => _publisher != null || _inner.IsCompleted;

        public void OnCompleted(Action continuation) => _inner.OnCompleted(continuation);

        public void UnsafeOnCompleted(Action continuation) => _inner.UnsafeOnCompleted(continuation);

        public Ambient.Scope GetResult() => (_publisher ?? _inner.GetResult()).StartQuery();
    }
}

/// <summary>Ready once the event loop runs and replication is ready: replication's own check passes earlier, when the
/// application could not yet serve.</summary>
sealed class BTDBNodeHealthCheck(BTDBNode node) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(node.IsReady
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy("The application is not ready."));
}
