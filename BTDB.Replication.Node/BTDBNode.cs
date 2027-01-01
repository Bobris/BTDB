using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using BTDB.BackendActions;
using BTDB.EventStoreLayer;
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
    internal static readonly TimeSpan ReadersTimeout = TimeSpan.FromSeconds(5);
    internal static readonly TrlSuccessor Genesis = new("1.trl", 1);
    static readonly IReadOnlyDictionary<string, string> EmptyPeers =
        new Dictionary<string, string>(StringComparer.Ordinal).AsReadOnly();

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
    readonly AsyncLocal<bool> _inInitializer = new();
    ReplicationFileSet? _files;
    BTreeKeyValueDB? _db;
    ObjectDB? _objects;
    LeaderTrlProgress? _progress;
    EventPublisher? _publisher;
    Task? _application;
    Task? _schemaCheck;
    int _started, _checking, _actionsRegistered, _initialized, _disposed;
    int _lastReportedRole = -1;
    volatile bool _stopped;
    volatile bool _runningInitializers;
    bool _schemaReady;
    ulong? _awaitingSchemaFrom; // Guarded by _progressLock.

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

    /// <summary>Last event ID applied to this node's database (0 before the publisher starts).</summary>
    public ulong LastAppliedEventId => Publisher?.LastAppliedEventId ?? 0;

    /// <summary>The running publisher; completes once startup replay is visible and <see cref="IsReady"/> has become
    /// true (so the node serves requests without 503).</summary>
    public Task<EventPublisher> Ready => _ready.Task;

    /// <summary>The running publisher, null until startup replay finishes.</summary>
    public EventPublisher? Publisher => Volatile.Read(ref _publisher);

    /// <summary>True once startup replay, replication readiness and all <see cref="IBTDBNodeInitializer"/>s have
    /// completed and the node is currently ready (not restoring, activating, detached, restarting, stopping, or stuck
    /// at an event this build cannot read). HTTP requests that need the database answer 503 while false.</summary>
    public bool IsReady => !_stopped && Volatile.Read(ref _initialized) != 0 &&
                           Publisher is { } publisher && !HasEnded(publisher) && _status.Current.Ready;

    // It applies no more events: it completed, or met one this build cannot read and only lets running requests finish.
    static bool HasEnded(EventPublisher publisher) =>
        publisher.Completion.IsCompleted || publisher.ConsumptionStopped != null;

    /// <summary>This node met an event its build cannot read, so its data only falls behind until it restarts.</summary>
    internal bool HasStoppedConsuming => Publisher?.ConsumptionStopped != null;

    /// <summary>Live cluster nodes mapped from <c>NodeId</c> to their peer URL, from presence. Empty in single-node
    /// mode or before the publisher starts.</summary>
    public IReadOnlyDictionary<string, string> GetLivePeers() =>
        IsCluster && Publisher is { } publisher ? publisher.Cluster.LiveNodeEndpoints : EmptyPeers;

    /// <summary>Looks up a live peer's URL by its <paramref name="nodeId"/> from cluster presence.</summary>
    public bool TryGetPeerUrl(string nodeId, [NotNullWhen(true)] out string? peerUrl)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        return GetLivePeers().TryGetValue(nodeId, out peerUrl);
    }

    /// <summary>The selected replication leader's peer URL from presence, or null in single-node mode or when not
    /// currently known.</summary>
    public string? LeaderPeerUrl =>
        IsCluster && Publisher is { } publisher && publisher.Cluster.LeaderNodeId is { } leaderId &&
        publisher.Cluster.LiveNodeEndpoints.TryGetValue(leaderId, out var url)
            ? url
            : null;

    EventPublisher? ActivePublisherForCaller()
    {
        if (_ready.Task.IsCompletedSuccessfully) return _ready.Task.Result;
        if (_inInitializer.Value && Publisher is { } initPublisher) return initPublisher;
        return null;
    }

    /// <summary>Waits until <see cref="IsReady"/> is currently true (returns immediately if ready, or awaits startup
    /// and recovery after a transient non-ready state). Fails if startup fails or the node stops.</summary>
    public async Task<EventPublisher> WaitUntilReadyAsync(CancellationToken cancellation = default)
    {
        var publisher = await _ready.Task.WaitAsync(cancellation).ConfigureAwait(false);
        if (IsReady) return publisher;
        if (_stopped || publisher.Completion.IsCompleted)
        {
            if (publisher.Completion.IsFaulted) await publisher.Completion.ConfigureAwait(false);
            throw new InvalidOperationException("The BTDB node is no longer running.");
        }
        ThrowIfStoppedConsuming(publisher);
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
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested && _stopped)
        {
            throw new InvalidOperationException("The BTDB node is no longer running.");
        }
        if (_stopped || publisher.Completion.IsCompleted)
            throw new InvalidOperationException("The BTDB node is no longer running.");
        ThrowIfStoppedConsuming(publisher);
        return publisher;
    }

    static void ThrowIfStoppedConsuming(EventPublisher publisher)
    {
        if (publisher.ConsumptionStopped is { } stopped)
            throw new InvalidOperationException("The BTDB node stopped consuming events and will restart.", stopped);
    }

    /// <summary>Opens a query scope immediately once <see cref="Ready"/> completed (or inside an
    /// <see cref="IBTDBNodeInitializer"/>), otherwise awaits <see cref="Ready"/> first and opens the scope in the
    /// caller's execution context. Zero-allocation fast path once started.</summary>
    public QueryScopeAwaitable StartQueryAsync(CancellationToken cancellation = default)
    {
        if (cancellation.IsCancellationRequested)
            return new(Task.FromCanceled<EventPublisher>(cancellation));
        if (ActivePublisherForCaller() is { } publisher)
            return new(publisher);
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

    /// <summary>Publishes with the node's publisher, awaiting <see cref="Ready"/> first while the node is starting.
    /// Inside an <see cref="IBTDBNodeInitializer"/>, publishes immediately without deadlocking on <see cref="Ready"/>.</summary>
    public ValueTask PublishAsync(PureEvent ev, CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(ev);
        return ActivePublisherForCaller() is { } publisher
            ? publisher.PublishAsync(ev, cancellation)
            : PublishWhenReadyAsync(ev, cancellation);
    }

    async ValueTask PublishWhenReadyAsync(PureEvent ev, CancellationToken cancellation)
    {
        var publisher = await Ready.WaitAsync(cancellation).ConfigureAwait(false);
        await publisher.PublishAsync(ev, cancellation).ConfigureAwait(false);
    }

    /// <summary>Publishes with the node's publisher and returns the consume's result, awaiting <see cref="Ready"/> first
    /// while the node is starting. Inside an <see cref="IBTDBNodeInitializer"/>, publishes immediately without
    /// deadlocking on <see cref="Ready"/>.</summary>
    public Task<TResult> PublishAndWaitAsync<TResult>(EventWithResult<TResult> ev,
        CancellationToken cancellation = default) where TResult : class
    {
        ArgumentNullException.ThrowIfNull(ev);
        return ActivePublisherForCaller() is { } publisher
            ? publisher.PublishAndWaitAsync(ev, cancellation)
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
        ActivePublisherForCaller() is { } publisher
            ? publisher.WaitForAppliedAsync(eventId, cancellation)
            : WaitForAppliedWhenReadyAsync(eventId, cancellation);

    async Task WaitForAppliedWhenReadyAsync(ulong eventId, CancellationToken cancellation)
    {
        var publisher = await Ready.WaitAsync(cancellation).ConfigureAwait(false);
        await publisher.WaitForAppliedAsync(eventId, cancellation).ConfigureAwait(false);
    }

    /// <summary>Completes once this node's database made visible every event the data topic had accepted when the call
    /// started (<see cref="EventPublisher.CatchUpAsync"/>), awaiting <see cref="Ready"/> first while the node is
    /// starting.</summary>
    public ValueTask<ulong> CatchUpAsync(CancellationToken cancellation = default) =>
        ActivePublisherForCaller() is { } publisher
            ? publisher.CatchUpAsync(cancellation)
            : CatchUpWhenReadyAsync(cancellation);

    async ValueTask<ulong> CatchUpWhenReadyAsync(CancellationToken cancellation)
    {
        var publisher = await Ready.WaitAsync(cancellation).ConfigureAwait(false);
        return await publisher.CatchUpAsync(cancellation).ConfigureAwait(false);
    }

    /// <summary>The HTTP helper's catch-up before a request's handler. When it fails or takes longer than
    /// <paramref name="timeout"/>, the handler still runs on this node's data, which may miss recent events, and a
    /// warning says so. Returns false only when <paramref name="aborted"/> ended it: the handler must not
    /// run.</summary>
    internal async Task<bool> CatchUpBeforeRequestAsync(string? path, TimeSpan timeout, CancellationToken aborted)
    {
        var started = _time.GetTimestamp();
        using var limit = new CancellationTokenSource(timeout, _time);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(aborted, limit.Token);
        try
        {
            await CatchUpAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (aborted.IsCancellationRequested)
        {
            return false;
        }
        catch (OperationCanceledException) when (limit.IsCancellationRequested)
        {
            _services.GetRequiredService<NodeMetrics>().CatchUpTimedOut();
            _logger.LogWarning("Catching up before {Path} did not finish within {Timeout}; serving this node's data, " +
                "which may miss events published through other nodes", path, timeout);
        }
        catch (Exception error)
        {
            _logger.LogWarning(error, "Catching up before {Path} failed after {Elapsed}; serving this node's data, " +
                "which may miss events published through other nodes: {Reason}", path, _time.GetElapsedTime(started),
                error.Message);
        }
        return true;
    }

    /// <summary>Waits until this node is ready, then runs <paramref name="action"/> once per activated local leader
    /// session until <paramref name="cancellation"/> is cancelled or the node stops. Cancels the callback's token on
    /// fencing, lease expiry, handoff or shutdown. Normal callback completion waits for the next leader session;
    /// callback failure faults the returned task.</summary>
    public async Task RunWhileLeaderAsync(Func<EventPublisher, CancellationToken, Task> action,
        CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(action);
        if (_stopped) return;
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellation, _stopping.Token);
        EventPublisher publisher;
        try { publisher = await Ready.WaitAsync(linked.Token).ConfigureAwait(false); }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested && _stopped)
        {
            return;
        }
        var leadership = _services.GetRequiredService<ReplicationLeadership>();
        try
        {
            await leadership.RunWhileLeaderAsync(leader => action(publisher, leader), linked.Token)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellation.IsCancellationRequested && _stopped)
        {
        }
    }

    /// <summary>Streams event-cursor changes on this node (with optional keepalive heartbeats) for Server-Sent Events
    /// or live caches, ending cleanly on cancellation, detachment during a rolling upgrade, or as soon as the host begins
    /// to stop: the server waits for the responses that stream it before this node stops.</summary>
    public async IAsyncEnumerable<NodeChangeNotification> WatchChangesAsync(TimeSpan? heartbeatInterval = null,
        [EnumeratorCancellation] CancellationToken cancellation = default)
    {
        if (heartbeatInterval is { } interval && interval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(heartbeatInterval), "Heartbeat interval must be positive.");
        var hostStopping = _lifetime.ApplicationStopping;
        if (_stopped || cancellation.IsCancellationRequested || hostStopping.IsCancellationRequested) yield break;
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellation, _stopping.Token, hostStopping);
        EventPublisher publisher;
        try
        {
            publisher = ActivePublisherForCaller() ?? await Ready.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (Exception) when (linked.IsCancellationRequested || _stopped)
        {
            yield break;
        }
        var seen = publisher.LastAppliedEventId;
        yield return new(seen, IsHeartbeat: false);
        while (!linked.IsCancellationRequested && !publisher.Completion.IsCompleted)
        {
            bool changed;
            // The source owns its timer: a callback of a separate one could still run after the source was disposed and
            // its exception would end the process.
            using var limit = heartbeatInterval is { } heartbeat ? new CancellationTokenSource(heartbeat, _time) : null;
            using (var ping = limit == null
                       ? null
                       : CancellationTokenSource.CreateLinkedTokenSource(linked.Token, limit.Token))
            {
                try
                {
                    await publisher.WaitForAppliedAsync(seen + 1, ping?.Token ?? linked.Token).ConfigureAwait(false);
                    changed = true;
                }
                catch (OperationCanceledException) when (ping != null && !linked.IsCancellationRequested)
                {
                    changed = false;
                }
                catch (Exception error) when (linked.IsCancellationRequested || publisher.Completion.IsCompleted ||
                                              error.InnerException is EventConsumptionStoppedException)
                {
                    yield break;
                }
            }
            if (changed) seen = publisher.LastAppliedEventId;
            yield return new(seen, IsHeartbeat: !changed);
        }
    }

    /// <summary>Reads the active backend actions coordinator's overview (workers, reservations and queue counts per
    /// priority) from any node; throws <see cref="IOException"/> while no coordinator runs or the leader is unreachable.</summary>
    public Task<ActionsOverview> GetActionsOverviewAsync(CancellationToken cancellation = default) =>
        _services.GetRequiredService<NodeActionsService>().GetOverviewAsync(cancellation);

    /// <summary>Records an operator decision in <c>leader.json</c> to skip a poison event. Call on the active leader;
    /// false means the write was rejected (not the leader or a concurrent change), so retry. Restart nodes afterwards
    /// to apply the decision.</summary>
    public ValueTask<bool> SkipEventAsync(ulong eventId, string reason, CancellationToken cancellation = default) =>
        EventPublisher.SkipEventAsync(_services.GetRequiredService<ReplicationApplicationData>(), eventId, reason,
            cancellation);

    /// <summary>Snapshot of this node's role, readiness, applied event cursor and cluster membership. Performs no I/O
    /// and works even while the node is starting or not ready.</summary>
    public NodeClusterStatusDto GetClusterStatus()
    {
        if (Publisher is { } publisher)
        {
            var cluster = publisher.Cluster;
            return new(NodeId, Role.ToString(), IsReady, cluster.LeaderNodeId, [.. cluster.LiveNodeIds],
                cluster.Settling, publisher.LastAppliedEventId)
            {
                LivePeerUrls = IsCluster ? new Dictionary<string, string>(cluster.LiveNodeEndpoints, StringComparer.Ordinal) : null
            };
        }
        return new(NodeId, Role.ToString(), IsReady, null, [], true, 0);
    }

    internal string GetNotReadyReason()
    {
        if (_stopped) return "The node is stopping.";
        if (_runningInitializers) return "Running startup initializers.";
        var current = _status.Current;
        if (current.Databases.Any(d => d.Detached))
            return "The database detached during a rolling upgrade.";
        if (Publisher?.ConsumptionStopped is { } stopped)
            return $"Event {stopped.EventId} cannot be read by this build; the process will restart.";
        if (current.Role == ReplicationNodeRole.Restoring)
            return "Restoring the database from canonical storage.";
        if (current.Role == ReplicationNodeRole.Activating)
            return "Activating as the replication leader.";
        if (current.Role is ReplicationNodeRole.RestartRequired or ReplicationNodeRole.Stopped)
            return $"Replication stopped ({current.Role}).";
        if (!_schemaReady)
            return $"Waiting for schema of application generation {_settings.ApplicationGeneration}.";
        if (Publisher is { Completion.IsCompleted: true })
            return "The event publisher is no longer running.";
        if (Publisher == null)
            return "Replaying the EventLog.";
        return $"Replication is not ready ({current.Role}).";
    }

    public async ValueTask<IReadOnlyList<ActivationDatabase>> RestoreAsync(CancellationToken cancellation)
    {
        if (_settings.EnsureStorageReadyAsync is { } ensureStorage)
            await ensureStorage(cancellation);
        await CloseDatabaseAsync();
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
            Compression = new KVDBLayer.NoCompressionStrategy(), RequireExplicitTransactions = true,
            // Named, so a later default cannot change them: every node and every build must split TRLs identically.
            TransactionLogSizeStrategy = ReplicationTransactionLogSizeStrategy.Instance
        }, cancellation);
        _objects = new ObjectDB();
        var dbOptions = new DBOptions();
        _settings.ConfigureObjectDB?.Invoke(dbOptions);
        dbOptions.WithoutAutoRegistrationOfRelations();
        _objects.Open(_db, false, dbOptions);
        Actions().RegisterTypes(_objects);
        _schemaReady = false;
        lock (_progressLock) _awaitingSchemaFrom = null;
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
            {
                AwaitSchema();
                return false;
            }
            _schemaReady = true;
            lock (_progressLock) _awaitingSchemaFrom = null;
            return true;
        }
        finally { _schema.Release(); }
    }

    void AwaitSchema()
    {
        ulong restored;
        using (var read = _objects!.StartReadOnlyTransaction()) restored = read.GetApplicationGeneration();
        lock (_progressLock)
        {
            if (_awaitingSchemaFrom == restored) return;
            _awaitingSchemaFrom = restored;
        }
        _logger.LogInformation(
            "Waiting for the schema of application generation {Generation}; the database holds generation {RestoredGeneration}",
            _settings.ApplicationGeneration, restored);
    }

    public ulong? AwaitingSchemaFrom(string database)
    {
        lock (_progressLock) return _awaitingSchemaFrom;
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

    internal bool IncludeHandler(Type handlerType) =>
        BTDBNodeHosting.MatchesHandlerFilter(handlerType, _settings.HandlerNamespaces, _settings.HandlerFilter);

    /// <summary>A restored node runs the application as soon as its history holds this build's schema: every node
    /// consumes the same events into its own database. Checked on every status report until then, one check at a time.</summary>
    async Task StartWithSchemaAsync()
    {
        try
        {
            if (await EnsureSchemaAsync(false, _stopping.Token)) StartApplication();
        }
        catch (OperationCanceledException) when (_stopped) { }
        catch (Exception error)
        {
            _logger.LogCritical(error, "Checking the schema failed; restarting the process");
            _lifetime.StopApplication();
        }
        finally { Volatile.Write(ref _checking, 0); }
    }

    void StartApplication()
    {
        if (Interlocked.Exchange(ref _started, 1) == 0)
            Volatile.Write(ref _application, RunApplicationAsync());
    }

    async Task RunApplicationAsync()
    {
        EventPublisher? publisher = null;
        try
        {
            var actions = Actions();
            var dispatcher = _settings.Handlers != null
                ? _settings.Handlers(_services)
                : new EventDispatcher().RegisterGenerated(ResolveEventHandler, IncludeHandler);
            actions.RegisterEvents(dispatcher);
            EventPublisherOptions publisherOptions = new()
            {
                Cluster = new EventCluster(_settings.NodeId, _services.GetRequiredService<ReplicationPresence>()),
                // The host's clock is the events' clock, so a test can move both.
                TimeProvider = _time,
                TypeNameMapper = _settings.TypeNameMapper,
                MaximumEventSize = _settings.MaximumEventSize,
                // An older build stops consuming at a newer one's first unreadable event, is not ready from then on,
                // lets running requests finish and restarts; waits for later consumes end with a timeout.
                Detachment = new EventDetachmentOptions(_services.GetRequiredService<ReplicationStatus>(), Database),
                Poison = _settings.EnablePoisonEventSkipping
                    ? new EventPoisonOptions(
                        _services.GetRequiredService<ReplicationApplicationData>(),
                        _services.GetRequiredService<ReplicationStatus>(),
                        Database,
                        _services.GetRequiredService<IEventLogStorage>(),
                        _settings.NodeId)
                    : null,
                OnConsumeFailed = (ev, error) => _logger.LogWarning(error,
                    "Event {EventId} ({EventType}) consume failed deterministically and was rolled back",
                    ev.EventId, ev.GetType().Name),
                OnEventSkipped = (eventId, reason) => _logger.LogWarning(
                    "Event {EventId} was skipped by leader decision: {Reason}", eventId, reason),
                // Logged at once: a follower's native history then diverges and replication may restart the node
                // before the publisher's own error surfaces.
                OnUnreadableEvent = (eventId, error) => _logger.LogWarning(error,
                    "Event {EventId} cannot be read by this build; consumption stops before it: {Reason}", eventId, error.Message),
                // One process owns a single node's storage, so catch-ups need not ask its event log.
                SoleWriter = !_settings.IsCluster,
                OnCatchUp = _services.GetRequiredService<NodeMetrics>().RecordCatchUp
            };
            if (_settings.ConfigureEventPublisher is { } configurePublisher)
                publisherOptions = configurePublisher(publisherOptions)
                    ?? throw new InvalidOperationException("ConfigureEventPublisher returned null.");
            publisher = new EventPublisher(_objects!, _services.GetRequiredService<IEventLog>().GetTopic(DataTopic),
                _services.GetRequiredService<IVersionedBlob>(), dispatcher, publisherOptions, _capture);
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
                catch (InvalidOperationException) when (_stopped || _lifetime.ApplicationStopping.IsCancellationRequested)
                {
                    _ready.TrySetCanceled();
                    return;
                }
            }
            _runningInitializers = true;
            _inInitializer.Value = true;
            try
            {
                foreach (var initializer in _services.GetServices<IBTDBNodeInitializer>())
                {
                    var initName = initializer.GetType().Name;
                    _logger.LogDebug("Running node initializer {Initializer}", initName);
                    await initializer.InitializeAsync(this, publisher, _stopping.Token);
                }
            }
            finally
            {
                _inInitializer.Value = false;
                _runningInitializers = false;
            }
            if (HasEnded(publisher))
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
        catch (OperationCanceledException) when (_stopped)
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
        finally
        {
            if (publisher != null)
            {
                Volatile.Write(ref _publisher, null);
                try { await publisher.DisposeAsync(); }
                catch (Exception) { /* already logged above */ }
            }
        }
    }

    /// <summary>The backend actions; the node's own get every generated handler the first time, resolved from the
    /// container once the instance exists, so a handler may depend on it.</summary>
    BackendActions.BackendActions Actions()
    {
        var actions = _services.GetRequiredService<BackendActions.BackendActions>();
        if (Interlocked.Exchange(ref _actionsRegistered, 1) == 0)
        {
            actions.DefaultPublisher ??= this;
            var existingFinishedFailed = actions.OnFinishedFailed;
            actions.OnFinishedFailed = (id, kind, error) =>
            {
                _logger.LogError(error, "Backend action {TenantId}/{ActionId} OnFinished ({Outcome}) threw an exception",
                    id.TenantId, id.ActionId, kind);
                existingFinishedFailed?.Invoke(id, kind, error);
            };
            var existingScheduledFailed = actions.OnScheduledStartFailed;
            actions.OnScheduledStartFailed = (name, error) =>
            {
                _logger.LogError(error, "Scheduled backend action {ActionName} failed to start", name);
                existingScheduledFailed?.Invoke(name, error);
            };
            if (_settings.RegisterGeneratedActions)
                actions.RegisterGenerated(ResolveActionHandler, IncludeHandler);
        }
        return actions;
    }

    object ResolveEventHandler(Type type) =>
        ResolveHandler(type, GeneratedEventHandlers.All.FirstOrDefault(h => h.HandlerType == type)?.CreateFromServices);

    object ResolveActionHandler(Type type) =>
        ResolveHandler(type, GeneratedActions.All.FirstOrDefault(a => a.HandlerType == type)?.CreateFromServices);

    object ResolveHandler(Type type, Func<IServiceProvider, object>? factory)
    {
        if (_services.GetService(type) is { } existing) return existing;
        if (factory != null) return _lateHandlers.GetOrAdd(type, _ => factory(_services));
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
        var previous = Interlocked.Exchange(ref _lastReportedRole, (int)role);
        if (previous != (int)role)
        {
            if (previous < 0)
                _logger.LogInformation("Node {NodeId} replication role is {Role}", _settings.NodeId, role);
            else
                _logger.LogInformation("Node {NodeId} replication role changed from {PreviousRole} to {Role}",
                    _settings.NodeId, (ReplicationNodeRole)previous, role);
        }
        if (role is ReplicationNodeRole.Follower or ReplicationNodeRole.Activating or ReplicationNodeRole.Leader &&
            Volatile.Read(ref _started) == 0 && !_stopped &&
            Interlocked.Exchange(ref _checking, 1) == 0)
            Volatile.Write(ref _schemaCheck, StartWithSchemaAsync());
    }

    public void DatabaseRemoved(string database) { }

    public ValueTask<ulong> CaptureInitializationCursorAsync(string database, CancellationToken cancellation) =>
        ValueTask.FromResult(0ul);

    public async Task StartAsync(CancellationToken cancellation)
    {
        _ = _services.GetRequiredService<NodeMetrics>(); // instantiate node metrics with the hosted service
        var storage = _services.GetRequiredService<NodeStorage>();
        var appRelations = ResolveRelations().Length - BackendActions.BackendActions.RelationTypes.Count;
        var eventHandlers = _settings.Handlers == null
            ? GeneratedEventHandlers.All.Count(h => IncludeHandler(h.HandlerType))
            : -1;
        var actionHandlers = _settings.RegisterGeneratedActions
            ? GeneratedActions.All.Count(a => IncludeHandler(a.HandlerType))
            : -1;
        _logger.LogInformation(
            "Starting BTDB node {NodeId} (cluster={ClusterId}, mode={Mode}, generation={Generation}, storage={StorageKind} at {StorageLocation}, appRelations={AppRelations}, eventHandlers={EventHandlers}, actionHandlers={ActionHandlers})",
            _settings.NodeId, _settings.ClusterId, _settings.IsCluster ? "cluster" : "single-node",
            _settings.ApplicationGeneration, storage.Kind, storage.Location, appRelations, eventHandlers, actionHandlers);
        if (appRelations == 0 && _settings.Relations == null && _settings.RelationNamespaces is not { Length: 0 })
            _logger.LogWarning(
                "No application relations were discovered; if relations live in another assembly, pass DomainAssemblies or verify BTDB.SourceGenerator is referenced.");
        if (_settings.Handlers == null && eventHandlers == 0)
            _logger.LogWarning(
                "No generated event handlers were discovered; if handlers live in another assembly, pass DomainAssemblies or verify BTDB.SourceGenerator is referenced.");
        if (_settings.EnsureStorageReadyAsync is { } ensureStorage)
            await ensureStorage(cancellation);
    }

    /// <summary>Stops the application while the EventLog and replication still run. Registered as a hosted service
    /// after them, so it stops first: the container disposes singletons in reverse creation order, and this node is
    /// created before the EventLog it reads, so waiting for its disposal would read from disposed storage.</summary>
    public Task StopAsync(CancellationToken cancellation) => StopRuntimeAsync(cancelStopping: Volatile.Read(ref _disposed) == 0);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        await StopRuntimeAsync(cancelStopping: true);
        foreach (var handler in _lateHandlers.Values)
            if (handler is IAsyncDisposable asyncDisposable) await asyncDisposable.DisposeAsync();
            else if (handler is IDisposable disposable) disposable.Dispose();
        _lateHandlers.Clear();
        await CloseDatabaseAsync();
        if (_files != null) await _files.DisposeAsync();
        _cache.Dispose();
        if (Canonical is IDisposable canonical) canonical.Dispose();
        _schema.Dispose();
        _stopping.Dispose();
    }

    /// <summary>Requests and background work read without anybody joining them, so a read may still be finishing here:
    /// new ones are refused, and the running ones get <see cref="ReadersTimeout"/> to end. A transaction that is still
    /// open then was forgotten, and the database throws on it.</summary>
    async Task CloseDatabaseAsync()
    {
        _objects?.Dispose();
        if (_db is { } db)
        {
            if (!await db.DrainTransactionsAsync(ReadersTimeout))
                _logger.LogError("Transactions still read the database {Timeout} after the node stopped", ReadersTimeout);
            db.Dispose();
        }
        _objects = null;
        _db = null;
    }

    async Task StopRuntimeAsync(bool cancelStopping)
    {
        _stopped = true;
        if (cancelStopping)
            await _stopping.CancelAsync();
        if (Volatile.Read(ref _publisher) is { } publisher)
            await publisher.DisposeAsync();
        if (Volatile.Read(ref _schemaCheck) is { } check)
            try { await check; }
            catch (Exception) { /* logged by StartWithSchemaAsync */ }
        if (Volatile.Read(ref _application) is { } application)
            try { await application; }
            catch (Exception) { /* logged by the application loop */ }
    }
}

/// <summary>Item yielded by <see cref="BTDBNode.WatchChangesAsync"/>.</summary>
public readonly record struct NodeChangeNotification(ulong EventId, bool IsHeartbeat);

/// <summary>
/// Runs once on node startup after the event publisher has replayed history and replication is ready, before
/// <see cref="BTDBNode.IsReady"/> becomes true and <see cref="BTDBNode.Ready"/> completes. Use this for startup
/// bootstrap or cleanup events (for example seeding initial records or expiring stale connections of this node) that
/// must finish before HTTP requests or background services use the node. Note that every node in a cluster runs
/// initializers on startup, so published seed events should be idempotent. <see cref="BTDBNode.StartQueryAsync"/> and
/// <see cref="IEventPublisher"/> methods dispatch directly to the running publisher while an initializer executes
/// (avoiding deadlocks on <see cref="BTDBNode.Ready"/>); do not await <see cref="BTDBNode.Ready"/> or
/// <see cref="BTDBNode.WaitUntilReadyAsync"/> directly inside an initializer.
/// </summary>
public interface IBTDBNodeInitializer
{
    Task InitializeAsync(BTDBNode node, EventPublisher publisher, CancellationToken cancellation);
}

/// <summary>What <see cref="BTDBNodeHosting.AddBTDBNode"/> resolved from <see cref="BTDBNodeOptions"/>.</summary>
sealed record NodeSettings(string ClusterId, string NodeId, string Endpoint, bool IsCluster, ulong ApplicationGeneration,
    Type[]? Relations, string[]? RelationNamespaces, string[]? HandlerNamespaces, Func<Type, bool>? HandlerFilter,
    Action<IObjectDBTransaction, ulong> Upgrade, Action<DBOptions>? ConfigureObjectDB, ITypeNameMapper? TypeNameMapper,
    bool EnablePoisonEventSkipping, Func<EventPublisherOptions, EventPublisherOptions>? ConfigureEventPublisher,
    int MaximumEventSize, Func<IServiceProvider, EventDispatcher>? Handlers, string CacheDirectory, IBindableReplicationStorage Canonical,
    Func<CancellationToken, Task>? EnsureStorageReadyAsync, bool FlushToDisk, CheckpointPolicy Checkpoints,
    TimeSpan DeletionDelay, int? ActionWorkerCpu, bool? ActionRunWorker,
    Action<BackendActions.BackendActionsOptions>? ConfigureActions, bool RegisterGeneratedActions, int? PeerPort);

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
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        IReadOnlyDictionary<string, object> data = new Dictionary<string, object>
        {
            ["nodeId"] = node.NodeId,
            ["role"] = node.Role.ToString(),
            ["isCluster"] = node.IsCluster,
            ["lastAppliedEventId"] = node.LastAppliedEventId
        };
        return Task.FromResult(node.IsReady
            ? HealthCheckResult.Healthy($"Role={node.Role}", data)
            : HealthCheckResult.Unhealthy(node.GetNotReadyReason(), data: data));
    }
}
