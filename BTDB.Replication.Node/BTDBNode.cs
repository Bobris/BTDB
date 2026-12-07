using BTDB.KVDBLayer;
using BTDB.ODBLayer;
using BTDB.Replication.EventLog;
using BTDB.Replication.EventSourcing;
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
public sealed class BTDBNode : IReplicationNodeHost, IHostedService, IAsyncDisposable
{
    public const string Database = "main";
    public const string DataTopic = "data";
    internal static readonly TrlSuccessor Genesis = new("1.trl", 1);

    readonly NodeSettings _settings;
    readonly IServiceProvider _services;
    readonly TimeProvider _time;
    readonly ILogger<BTDBNode> _logger;
    readonly IHostApplicationLifetime _lifetime;
    readonly OnDiskReplicationFileStorage _cache;
    readonly TransactionLogCapture _capture = new();
    readonly SemaphoreSlim _schema = new(1);
    readonly Lock _progressLock = new();
    readonly CancellationTokenSource _stopping = new();
    readonly TaskCompletionSource<EventPublisher> _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    ReplicationFileSet? _files;
    BTreeKeyValueDB? _db;
    ObjectDB? _objects;
    LeaderTrlProgress? _progress;
    EventPublisher? _publisher;
    Task? _application;
    int _started, _checking;
    bool _schemaReady;

    internal BTDBNode(NodeSettings settings, IServiceProvider services, TimeProvider time, ILogger<BTDBNode> logger,
        IHostApplicationLifetime lifetime)
    {
        _settings = settings;
        _services = services;
        _time = time;
        _logger = logger;
        _lifetime = lifetime;
        _cache = new(settings.CacheDirectory, settings.FlushToDisk);
        Canonical = settings.Canonical;
    }

    /// <summary>The database's canonical storage, owned and disposed by this node.</summary>
    public IBindableReplicationStorage Canonical { get; }

    public string NodeId => _settings.NodeId;

    public ReplicationNodeRole Role { get; private set; } = ReplicationNodeRole.Restoring;

    /// <summary>The running publisher; completes once the startup replay is visible.</summary>
    public Task<EventPublisher> Ready => _ready.Task;

    /// <summary>The running publisher, null until <see cref="Ready"/> completes.</summary>
    public EventPublisher? Publisher => Volatile.Read(ref _publisher);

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
        _services.GetRequiredService<BackendActions.BackendActions>().RegisterTypes(_objects);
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
            if (mayWrite)
                await _objects!.InitializeRelations(_settings.Relations, _settings.ApplicationGeneration, _settings.Upgrade);
            else if (!await _objects!.TryInitializeRelationsWithoutWriting(_settings.Relations, _settings.ApplicationGeneration))
                return false;
            _schemaReady = true;
            return true;
        }
        finally { _schema.Release(); }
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
            var actions = _services.GetRequiredService<BackendActions.BackendActions>();
            var dispatcher = _settings.Handlers(_services);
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
                    Detachment = new EventDetachmentOptions(_services.GetRequiredService<ReplicationStatus>(), Database)
                },
                _capture);
            await publisher.StartAsync(_stopping.Token);
            Volatile.Write(ref _publisher, publisher);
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
        Role = role;
        if (role is ReplicationNodeRole.Follower or ReplicationNodeRole.Activating or ReplicationNodeRole.Leader &&
            Volatile.Read(ref _started) == 0)
            _ = StartWithSchemaAsync();
    }

    public void DatabaseRemoved(string database) { }

    public ValueTask<ulong> CaptureInitializationCursorAsync(string database, CancellationToken cancellation) =>
        ValueTask.FromResult(0ul);

    public Task StartAsync(CancellationToken cancellation) => Task.CompletedTask;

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
        _objects?.Dispose();
        _db?.Dispose();
        if (_files != null) await _files.DisposeAsync();
        _cache.Dispose();
        if (Canonical is IDisposable canonical) canonical.Dispose();
    }
}

/// <summary>What <see cref="BTDBNodeHosting.AddBTDBNode"/> resolved from <see cref="BTDBNodeOptions"/>.</summary>
sealed record NodeSettings(string ClusterId, string NodeId, string Endpoint, bool IsCluster, ulong ApplicationGeneration,
    Type[] Relations, Action<IObjectDBTransaction, ulong> Upgrade, Func<IServiceProvider, EventDispatcher> Handlers,
    string CacheDirectory, IBindableReplicationStorage Canonical, bool FlushToDisk, CheckpointPolicy Checkpoints,
    TimeSpan DeletionDelay, Action<BackendActions.BackendActionsOptions>? ConfigureActions);

/// <summary>Ready once the event loop runs: replication's own check passes earlier, when the application could not yet serve.</summary>
sealed class BTDBNodeHealthCheck(BTDBNode node) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default) =>
        Task.FromResult(node.Publisher != null
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy("The application has not started."));
}
