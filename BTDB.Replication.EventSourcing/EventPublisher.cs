using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;
using BTDB.EventStoreLayer;
using BTDB.KVDBLayer;
using BTDB.ODBLayer;
using BTDB.Replication.EventLog;

namespace BTDB.Replication.EventSourcing;

public sealed record EventPublisherOptions
{
    public int MaximumBatchSize { get; init; } = 32;
    public int BufferedEvents { get; init; } = 256;
    /// <summary>Serialized bytes of events read ahead of consumption, including those of the batch being consumed.
    /// One event always fits, however large.</summary>
    public long BufferedBytes { get; init; } = 64 * 1024 * 1024;
    /// <summary>Largest serialized event; a larger one fails with <see cref="EventTooLargeException"/> before its data
    /// publication. Keep it at most the data topic's EventLog <see cref="EventLogOptions.MaxRecordSize"/>.</summary>
    public int MaximumEventSize { get; init; } = new EventLogOptions().MaxRecordSize;
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
    public Func<Guid> NewPublicationId { get; init; } = Guid.NewGuid;
    public ITypeNameMapper? TypeNameMapper { get; init; }
    public EventCluster? Cluster { get; init; }

    /// <summary>Classifies an exception from <c>Consume</c>. A fatal one is probably not deterministic (out of memory,
    /// I/O, cancellation): the publisher stops and retries the event after restart. Any other exception counts as
    /// deterministic, so every node gets it: the event's transaction rolls back, only the cursor advances, and its
    /// local publication fails with the exception.</summary>
    public Func<Exception, bool> IsFatalConsumeException { get; init; } = DefaultIsFatalConsumeException;

    /// <summary>Called on every node for an event whose <c>Consume</c> failed deterministically, before its batch is
    /// visible. An exception from the callback stops the publisher.</summary>
    public Action<Event, Exception>? OnConsumeFailed { get; init; }

    /// <summary>Called with the event ID and reason for every event skipped by a leader.json decision.</summary>
    public Action<ulong, string>? OnEventSkipped { get; init; }

    /// <summary>Called once with the event ID and the error when this node meets an event it cannot read (its type or
    /// data names a type this build cannot load), before it waits for detachment or stops; the events before it are
    /// applied. Log it: the node may restart before the publisher's error surfaces. Exceptions from it are ignored.</summary>
    public Action<ulong, Exception>? OnUnreadableEvent { get; init; }

    /// <summary>Detects events whose consumption never completes and skips them on every node.</summary>
    public EventPoisonOptions? Poison { get; init; }

    /// <summary>Stops consumption gracefully on a node meeting an event it cannot read.</summary>
    public EventDetachmentOptions? Detachment { get; init; }

    /// <summary>True when this publisher is the data topic's only writer, as on a single node that holds its
    /// storage's lock. <see cref="EventPublisher.CatchUpAsync"/> then asks the topic nothing: every publication returns
    /// only after it was consumed here, and startup replays the earlier ones.</summary>
    public bool SoleWriter { get; init; }

    /// <summary>Called when a <see cref="EventPublisher.CatchUpAsync"/> ends, for metrics. Exceptions from it are
    /// ignored.</summary>
    public Action<EventCatchUpReport>? OnCatchUp { get; init; }

    public static bool DefaultIsFatalConsumeException(Exception error) => error switch
    {
        OutOfMemoryException or InsufficientExecutionStackException or OperationCanceledException or IOException
            or TimeoutException or ObjectDisposedException or ThreadInterruptedException => true,
        AggregateException aggregate => aggregate.InnerExceptions.Any(DefaultIsFatalConsumeException),
        _ => error.InnerException is { } inner && DefaultIsFatalConsumeException(inner)
    };
}

/// <summary>How a <see cref="EventPublisher.CatchUpAsync"/> ended.</summary>
/// <param name="Duration">From the call to its end, on <see cref="EventPublisherOptions.TimeProvider"/>.</param>
/// <param name="EventId">The event ID it waited for; null when it ended before it learned one.</param>
/// <param name="Lag">How many events this node had not applied yet when it learned <paramref name="EventId"/>.</param>
/// <param name="Error">Null when it succeeded.</param>
/// <param name="Cancelled">It ended because its caller cancelled it.</param>
public readonly record struct EventCatchUpReport(TimeSpan Duration, ulong? EventId, ulong Lag, Exception? Error,
    bool Cancelled);

/// <summary>An event whose serialized form exceeds <see cref="EventPublisherOptions.MaximumEventSize"/>; nothing of it was
/// published to the data topic.</summary>
public sealed class EventTooLargeException(Type eventType, int size, int maximumSize)
    : Exception($"Event {eventType.Name} serializes to {size} bytes, more than the maximum event size {maximumSize}.")
{
    public Type EventType { get; } = eventType;
    public int Size { get; } = size;
    public int MaximumSize { get; } = maximumSize;
}

/// <summary>Replays an ordered EventLog data topic into an already restored and schema-initialized ObjectDB, with
/// Layer2 metadata in one versioned blob. Does not own the database, topic or blob; stop this publisher before
/// disposing any of them.</summary>
public sealed class EventPublisher : IEventPublisher, IAsyncDisposable
{
    readonly IEventTopic _topic;
    readonly Layer2EventCodec _codec;
    readonly SemaphoreSlim _publishing = new(1);
    readonly object _bufferLock = new();
    long _bufferedBytes;
    TaskCompletionSource _bufferReleased = NewSignal();
    readonly IEventDispatcher _dispatcher;
    readonly EventPublisherOptions _options;
    readonly TransactionLogCapture? _capture;
    readonly ConcurrentDictionary<Guid, TaskCompletionSource<object?>> _pending = new();
    readonly EventAttemptJournal? _attempts;
    Dictionary<ulong, string> _skips = new();
    ulong _windowEnd;
    bool _windowDurable;
    ulong _canonicalEventId;
    readonly CancellationTokenSource _stop = new();
    readonly CancellationToken _lifetime;
    readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    readonly object _progressLock = new();
    LeaderTrlProgress? _progress;
    Task _run = Task.CompletedTask;
    Exception? _fault;
    ulong _lastApplied;
    /// <summary>Completed and replaced each time a batch becomes visible; see <see cref="WaitForAppliedAsync"/>.</summary>
    TaskCompletionSource _applied = new(TaskCreationOptions.RunContinuationsAsynchronously);
    volatile bool _stopped;
    // Set once this node stopped consuming at an unreadable event; waits for a local consume then end with a
    // TimeoutException.
    EventConsumptionStoppedException? _consumptionStopped;
    ulong _replayEnd;
    int _started, _disposed;

    /// <param name="metadata">The Layer2 metadata file of the data topic, shared by every node; it is bound to the
    /// topic's name and created on the first publication.</param>
    public EventPublisher(IObjectDB database, IEventTopic dataTopic, IVersionedBlob metadata, IEventDispatcher dispatcher,
        EventPublisherOptions? options = null, TransactionLogCapture? capture = null)
    {
        Database = database ?? throw new ArgumentNullException(nameof(database));
        _topic = dataTopic ?? throw new ArgumentNullException(nameof(dataTopic));
        ArgumentNullException.ThrowIfNull(metadata);
        _dispatcher = dispatcher ?? throw new ArgumentNullException(nameof(dispatcher));
        _options = options ?? new();
        if (_options.MaximumBatchSize <= 0 || _options.BufferedEvents <= 0 || _options.BufferedBytes <= 0 ||
            _options.MaximumEventSize <= 0)
            throw new ArgumentOutOfRangeException(nameof(options));
        ArgumentNullException.ThrowIfNull(_options.TimeProvider);
        ArgumentNullException.ThrowIfNull(_options.NewPublicationId);
        ArgumentNullException.ThrowIfNull(_options.IsFatalConsumeException);
        if (_options.Detachment is { DrainTimeout: var drain } && drain <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options));
        if (_options.Poison is { } poison)
        {
            if (poison.Attempts <= 0 || poison.DecisionRetryInterval <= TimeSpan.Zero || poison.DecisionTimeout <= TimeSpan.Zero)
                throw new ArgumentOutOfRangeException(nameof(options));
            if (capture == null)
                throw new ArgumentException("Skipping poison events needs the database's TransactionLogCapture.", nameof(capture));
            _attempts = new(poison.AttemptStorage,
                $"event-attempts/{Uri.EscapeDataString(dataTopic.Name)}/{Uri.EscapeDataString(poison.NodeId)}",
                poison.Attempts);
        }
        if (dispatcher is EventDispatcher typed) typed.Freeze();
        _codec = new(metadata, dataTopic.Name, _options.TypeNameMapper);
        _capture = capture;
        _lifetime = _stop.Token;
        _options.Cluster?.Attach();
    }

    internal IObjectDB Database { get; }
    public ulong LastAppliedEventId => Volatile.Read(ref _lastApplied);

    /// <summary>Completes once this node's database made the event visible: <see cref="LastAppliedEventId"/> reached
    /// it. Waiters are woken once per visible batch, without polling. Fails when the publisher stopped first.</summary>
    public async Task WaitForAppliedAsync(ulong eventId, CancellationToken cancellation = default)
    {
        while (true)
        {
            // The signal before the cursor: a batch writes the cursor before it completes the signal it replaces.
            var signal = Volatile.Read(ref _applied);
            if (LastAppliedEventId >= eventId) return;
            if (NotApplying() is { } error) throw error;
            await signal.Task.WaitAsync(cancellation).ConfigureAwait(false);
        }
    }

    /// <summary>Completes once this node's database made visible every event the data topic had accepted when the call
    /// started, refreshes the caller's query scope and returns that event ID (0 while the topic is empty). Every
    /// publication that returned on any node before the call is then visible here.</summary>
    /// <remarks>The event ID is the topic's <see cref="EventLogBounds.Next"/>, which covers every receipt completed
    /// before the call; the EventLog shares that request among concurrent calls. With
    /// <see cref="EventPublisherOptions.SoleWriter"/> it is <see cref="LastAppliedEventId"/> once startup replay
    /// finished, without a request. A publisher that stopped, or a node that stopped consuming, fails at once as
    /// <see cref="WaitForAppliedAsync"/> does, without asking for it. Disposal ends a call that is still waiting for
    /// it. Every call ends with <see cref="EventPublisherOptions.OnCatchUp"/>.</remarks>
    public async ValueTask<ulong> CatchUpAsync(CancellationToken cancellation = default)
    {
        var started = _options.TimeProvider.GetTimestamp();
        ulong? eventId = null;
        ulong lag = 0;
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (NotApplying() is { } error) throw error;
            var target = _options.SoleWriter
                ? await ReplayedAsync(cancellation).ConfigureAwait(false)
                : await TopicEndAsync(cancellation).ConfigureAwait(false);
            eventId = target;
            var applied = LastAppliedEventId;
            lag = target > applied ? target - applied : 0;
            await WaitForAppliedAsync(target, cancellation).ConfigureAwait(false);
            Ambient.RefreshQueryIfActive(this);
            ReportCatchUp(started, eventId, lag, null, cancellation);
            return target;
        }
        catch (Exception error)
        {
            ReportCatchUp(started, eventId, lag, error, cancellation);
            throw;
        }
    }

    async ValueTask<ulong> TopicEndAsync(CancellationToken cancellation)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellation, _lifetime);
        try
        {
            return (await _topic.GetBoundsAsync(linked.Token).ConfigureAwait(false)).Next;
        }
        catch (OperationCanceledException) when (_lifetime.IsCancellationRequested &&
                                                 !cancellation.IsCancellationRequested)
        {
            throw Volatile.Read(ref _fault) ?? new OperationCanceledException("Event publisher stopped.");
        }
    }

    // The only writer: what returned before the call is applied, once startup replayed what returned before the start.
    async ValueTask<ulong> ReplayedAsync(CancellationToken cancellation)
    {
        await _ready.Task.WaitAsync(cancellation).ConfigureAwait(false);
        return LastAppliedEventId;
    }

    void ReportCatchUp(long started, ulong? eventId, ulong lag, Exception? error, CancellationToken cancellation)
    {
        if (_options.OnCatchUp is not { } report) return;
        try
        {
            report(new(_options.TimeProvider.GetElapsedTime(started), eventId, lag, error,
                error is OperationCanceledException && cancellation.IsCancellationRequested));
        }
        catch (Exception) { } // only a report
    }

    // Why waits for events not yet applied cannot succeed; null while this node applies events.
    Exception? NotApplying() =>
        _stopped ? _fault ?? new OperationCanceledException("Event publisher stopped.")
        : Volatile.Read(ref _consumptionStopped) is { } stopped ? StoppedWait(stopped)
        : null;

    void Applied() => Interlocked.Exchange(ref _applied, new(TaskCreationOptions.RunContinuationsAsynchronously))
        .TrySetResult();
    /// <summary>Atomic complete batch cut for IReplicationNodeHost.GetProgress, when a capture was supplied.</summary>
    public LeaderTrlProgress? Progress { get { lock (_progressLock) return _progress; } }
    /// <summary>Faults when replay, consumption or input fails. Hosts must observe it and arrange restart.</summary>
    public Task Completion => _run;
    /// <summary>Why this node consumes nothing more: set as soon as it meets an event it cannot read while
    /// <see cref="EventPublisherOptions.Detachment"/> is configured, null before. Its database then only falls behind,
    /// so a host must send it no new requests; <see cref="Completion"/> faults once the running ones had
    /// <see cref="EventDetachmentOptions.DrainTimeout"/> to finish.</summary>
    public EventConsumptionStoppedException? ConsumptionStopped => Volatile.Read(ref _consumptionStopped);
    public Ambient.Scope StartQuery() => Ambient.StartQuery(this);
    /// <summary>The node ID of the configured <see cref="EventPublisherOptions.Cluster"/>, the replication node's
    /// <c>LeaderCandidate.NodeId</c>; null without one.</summary>
    public string? SelfNodeId => _options.Cluster?.SelfNodeId;
    public EventClusterSnapshot Cluster => (_options.Cluster ??
        throw new InvalidOperationException("Configure EventPublisherOptions.Cluster for node discovery.")).Current;

    /// <summary>Captures the durable input end, replays to it and then follows live events. May be called once.</summary>
    public Task StartAsync(CancellationToken cancellation = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Interlocked.CompareExchange(ref _started, 1, 0) != 0)
            throw new InvalidOperationException("The publisher is already started.");
        using (ExecutionContext.SuppressFlow()) _run = Task.Run(RunAsync);
        return _ready.Task.WaitAsync(cancellation);
    }

    // These entry points deliberately are not async: Validate finishes on the caller's stack.
    public ValueTask PublishAsync(PureEvent ev, CancellationToken cancellation = default)
    {
        var (rejection, task) = Publish(ev, cancellation);
        return rejection != null ? ValueTask.CompletedTask : new(task!);
    }

    public Task<TResult> PublishAndWaitAsync<TResult>(EventWithResult<TResult> ev,
        CancellationToken cancellation = default) where TResult : class
    {
        var (rejection, task) = Publish(ev, cancellation);
        return rejection != null ? Task.FromResult((TResult)rejection) : ResultAsync<TResult>(task!);
    }

    (object? Rejection, Task<object?>? Task) Publish(Event ev, CancellationToken cancellation)
    {
        ArgumentNullException.ThrowIfNull(ev);
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Volatile.Read(ref _fault) is { } fault) throw new InvalidOperationException("Event consumption failed.", fault);
        if (!_ready.Task.IsCompletedSuccessfully) throw new InvalidOperationException("Await StartAsync before publishing.");
        cancellation.ThrowIfCancellationRequested();
        ev.EventId = 0;
        ev.When = _options.TimeProvider.GetUtcNow().UtcDateTime;
        using var scope = StartQuery();
        var rejection = _dispatcher.Validate(ev);
        if (rejection != null) return (rejection, null);
        var stored = new StoredEvent { PublicationId = _options.NewPublicationId(), Event = ev };
        var completion = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        if (stored.PublicationId == Guid.Empty || !_pending.TryAdd(stored.PublicationId, completion))
            throw new InvalidOperationException("Publication IDs must be nonempty and unique.");
        // Still published for the leader to consume, but this node will never consume it.
        if (Volatile.Read(ref _consumptionStopped) is { } stopped) completion.TrySetException(StoppedWait(stopped));
        return (null, PublishStoredAsync(stored, completion, cancellation));
    }

    async Task<object?> PublishStoredAsync(StoredEvent stored, TaskCompletionSource<object?> completion,
        CancellationToken cancellation)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellation, _lifetime);
        try
        {
            ValueTask<ulong> writing;
            await _publishing.WaitAsync(linked.Token).ConfigureAwait(false);
            try
            {
                // New types are written to the metadata file before the data that uses them.
                var bytes = await _codec.SerializeAsync(stored, linked.Token).ConfigureAwait(false);
                if (bytes.Length > _options.MaximumEventSize)
                    throw new EventTooLargeException(stored.Event.GetType(), bytes.Length, _options.MaximumEventSize);
                writing = _topic.PublishAsync(bytes, linked.Token);
            }
            finally { _publishing.Release(); }
            var offset = await writing.ConfigureAwait(false);
            stored.Event.EventId = checked(offset + 1);
            // RunAsync resolves every pending result. Linking this wait to _lifetime can cancel
            // an already committed prefix before its asynchronous result continuation runs after a later failure.
            var result = await completion.Task.WaitAsync(cancellation).ConfigureAwait(false);
            Ambient.RefreshQueryIfActive(this);
            return result;
        }
        finally { _pending.TryRemove(stored.PublicationId, out _); }
    }

    /// <summary>Records an operator decision in leader.json to skip an event, for example one that stops every
    /// publisher. Call it on the active leader: false means the write was rejected (not the leader, or a concurrent
    /// change), so retry. Publishers apply decisions when they start: restart them afterwards. Never skip an event some
    /// node already consumed.</summary>
    public static ValueTask<bool> SkipEventAsync(ReplicationApplicationData applicationData, ulong eventId, string reason,
        CancellationToken cancellation = default)
    {
        ArgumentNullException.ThrowIfNull(applicationData);
        return SkipEventAsync(new ApplicationDataSkipDecisions(applicationData), eventId, reason, cancellation);
    }

    internal static ValueTask<bool> SkipEventAsync(IEventSkipDecisions decisions, ulong eventId, string reason,
        CancellationToken cancellation)
    {
        ArgumentOutOfRangeException.ThrowIfZero(eventId);
        ArgumentException.ThrowIfNullOrWhiteSpace(reason);
        return EventSkips.TryUpdateAsync(decisions, (eventId, reason), 0, TimeSpan.FromSeconds(1), TimeProvider.System,
            cancellation);
    }

    static async Task<TResult> ResultAsync<TResult>(Task<object?> task) where TResult : class =>
        (TResult)(await task.ConfigureAwait(false) ?? throw new InvalidOperationException("The handler returned no result."));

    async Task RunAsync()
    {
        Task? reading = null;
        try
        {
            using (var read = Database.StartReadOnlyTransaction()) Volatile.Write(ref _lastApplied, read.GetCommitUlong());
            Applied();
            UpdateProgress();
            await _codec.LoadAsync(_lifetime).ConfigureAwait(false);
            var bounds = await _topic.GetBoundsAsync(_lifetime).ConfigureAwait(false);
            if (_lastApplied < bounds.First || _lastApplied > bounds.Next)
                throw new EventLogOffsetNotAvailableException("The database cursor is outside retained EventLog history.");
            _replayEnd = bounds.Next;
            if (_options.Poison is { } poison)
            {
                _skips = EventSkips.Parse((await poison.Decisions.ReadAsync(_lifetime).ConfigureAwait(false)).Value);
                await _attempts!.LoadAsync(_lifetime).ConfigureAwait(false);
                _windowEnd = checked(_lastApplied + (ulong)_options.MaximumBatchSize);
            }
            if (_lastApplied == _replayEnd) await ReadyAsync().ConfigureAwait(false);
            var channel = Channel.CreateBounded<(ulong Offset, StoredEvent? Stored, int Size)>(new BoundedChannelOptions(_options.BufferedEvents)
                { SingleReader = true, SingleWriter = true });
            reading = ReadAsync(channel.Writer, _lastApplied);
            try
            {
                while (await channel.Reader.WaitToReadAsync(_lifetime).ConfigureAwait(false))
                {
                    var completed = new List<(TaskCompletionSource<object?> Completion, object? Result, Exception? Error)>();
                    var postCommit = new List<Action>();
                    var cursor = _lastApplied;
                    Exception? failure = null;
                    try
                    {
                        for (var count = 0; count < _options.MaximumBatchSize && !AtWindowEnd(cursor) &&
                                            channel.Reader.TryRead(out var record); count++)
                        {
                            _lifetime.ThrowIfCancellationRequested();
                            var (offset, stored, size) = record;
                            if (offset != cursor) throw new InvalidDataException("Nonconsecutive event input.");
                            var eventId = checked(offset + 1);
                            var skip = stored == null ? _skips[eventId] : null;
                            if (skip == null && _attempts != null && offset < _windowEnd &&
                                await _attempts.BeforeAttemptAsync(offset, _lifetime).ConfigureAwait(false))
                            {
                                var options = _options.Poison!;
                                skip = await DecideSkipAsync(eventId,
                                    $"Consumption on node '{options.NodeId}' did not complete in {options.Attempts} attempts.")
                                    .ConfigureAwait(false);
                            }
                            if (skip != null)
                            {
                                await CommitCursorAsync(eventId).ConfigureAwait(false);
                                if (stored != null && _pending.TryGetValue(stored.PublicationId, out var skipped))
                                    completed.Add((skipped, null, new EventSkippedException(eventId, skip)));
                                _options.OnEventSkipped?.Invoke(eventId, skip);
                            }
                            else
                            {
                                var ev = stored!.Event;
                                ev.EventId = eventId;
                                object? result = null;
                                Exception? rejected = null;
                                UnreadableEventDataException? unreadable = null;
                                using (var transaction = await Database.StartWritingTransaction(eventId, inBatch: true).ConfigureAwait(false))
                                {
                                    using var scope = Ambient.StartConsume(this, transaction, ev, offset < _replayEnd);
                                    try { result = _dispatcher.Consume(ev); }
                                    catch (UnreadableEventDataException error)
                                    {
                                        unreadable = error;
                                        // Nodes that can read the event commit it here, so a leader must not publish
                                        // this rollback: they would diverge from it and restart.
                                        _capture?.Stop();
                                    }
                                    catch (Exception error) when (!_options.IsFatalConsumeException(error)) { rejected = error; }
                                    if (rejected == null && unreadable == null)
                                    {
                                        transaction.Commit();
                                        postCommit.AddRange(scope.PostCommit);
                                    }
                                }
                                // Rolled back and not passed: the events before it are applied, as when reading fails.
                                if (unreadable != null) throw new UnreadableEventException(offset, unreadable);
                                if (rejected != null)
                                {
                                    // Every node gets the same exception: discard the event's writes, keep its position.
                                    await CommitCursorAsync(eventId).ConfigureAwait(false);
                                    _options.OnConsumeFailed?.Invoke(ev, rejected);
                                }
                                if (_pending.TryGetValue(stored.PublicationId, out var pending))
                                    completed.Add((pending, result, rejected));
                            }
                            cursor = eventId;
                            ReleaseBuffer(size);
                        }
                    }
                    catch (Exception error) { failure = error; }
                    Database.FinishTransactionBatchAfterCurrentTransaction();
                    Volatile.Write(ref _lastApplied, cursor);
                    Applied();
                    UpdateProgress();
                    if (failure == null && cursor >= _replayEnd && !_ready.Task.IsCompleted)
                        await ReadyAsync().ConfigureAwait(false);
                    foreach (var action in postCommit)
                    {
                        try
                        {
                            using var scope = StartQuery();
                            action();
                        }
                        catch (Exception error)
                        {
                            failure = failure == null ? error : new AggregateException(failure, error);
                        }
                    }
                    foreach (var (completion, result, error) in completed)
                        if (error != null) completion.TrySetException(error);
                        else completion.TrySetResult(result);
                    if (failure != null) ExceptionDispatchInfo.Throw(failure);
                    if (AtWindowEnd(cursor))
                    {
                        // Leave the attempt window only once a restart would restore beyond it.
                        var window = _options.Poison!;
                        await window.WaitForCanonicalAsync(Progress!.Value, _lifetime).ConfigureAwait(false);
                        _windowDurable = true;
                        _canonicalEventId = cursor;
                        await PruneSkipsAsync(window).ConfigureAwait(false);
                    }
                }
            }
            catch (UnreadableEventException unreadable) when (_options.Detachment is { } detachment &&
                                                               !_lifetime.IsCancellationRequested)
            {
                // The events before it were consumed: the reader fails only after the records it delivered.
                await StopConsumingAsync(detachment, unreadable).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (_lifetime.IsCancellationRequested && Volatile.Read(ref _fault) == null)
        {
            _ready.TrySetCanceled(_lifetime);
        }
        catch (Exception error)
        {
            if (error is UnreadableEventException unreadable)
            {
                ReportUnreadable(unreadable);
                error = unreadable.InnerException!;
            }
            // Cancellation caused by an earlier fault (input reader) reports that root cause.
            Fail(error);
            ExceptionDispatchInfo.Throw(Volatile.Read(ref _fault)!);
        }
        finally
        {
            _stop.Cancel();
            _stopped = true;
            Applied(); // waiters see the stop
            foreach (var completion in _pending.Values)
                completion.TrySetException(_fault ?? new OperationCanceledException("Event publisher stopped."));
            if (reading != null)
                try { await reading.ConfigureAwait(false); }
                catch (OperationCanceledException) when (_lifetime.IsCancellationRequested) { }
            if (_options.Cluster is { } cluster) await cluster.StopAsync().ConfigureAwait(false);
        }

        bool AtWindowEnd(ulong cursor) => _attempts != null && !_windowDurable && cursor == _windowEnd;

        async Task ReadyAsync()
        {
            if (_options.Cluster is { } cluster) await cluster.RegisterAsync(_lifetime).ConfigureAwait(false);
            _ready.TrySetResult();
        }
    }

    // Waits for a local consume end at once, detached or not: this build never gets past the event. Ends only by
    // throwing: the deserialization error when the database does not detach in time, EventConsumptionStoppedException
    // once a detached node's running requests had the drain timeout to finish, or OperationCanceledException when
    // disposed.
    async Task StopConsumingAsync(EventDetachmentOptions detachment, UnreadableEventException unreadable)
    {
        var error = unreadable.InnerException!;
        var stopped = new EventConsumptionStoppedException(checked(unreadable.Offset + 1), error);
        Volatile.Write(ref _consumptionStopped, stopped);
        ReportUnreadable(unreadable);
        Applied(); // WaitForAppliedAsync waiters see the stop
        foreach (var completion in _pending.Values) completion.TrySetException(StoppedWait(stopped));
        using (var timeout = new CancellationTokenSource(detachment.DrainTimeout, _options.TimeProvider))
        using (var linked = CancellationTokenSource.CreateLinkedTokenSource(_lifetime, timeout.Token))
        {
            try { await detachment.WaitForDetachedAsync(linked.Token).ConfigureAwait(false); }
            catch (OperationCanceledException) when (timeout.IsCancellationRequested && !_lifetime.IsCancellationRequested)
            {
                ExceptionDispatchInfo.Throw(error);
            }
        }
        await Task.Delay(detachment.DrainTimeout, _options.TimeProvider, _lifetime).ConfigureAwait(false);
        throw stopped;
    }

    void ReportUnreadable(UnreadableEventException unreadable)
    {
        try { _options.OnUnreadableEvent?.Invoke(checked(unreadable.Offset + 1), unreadable.InnerException!); }
        catch (Exception) { } // only a report: it must not change how consumption stops
    }

    static TimeoutException StoppedWait(EventConsumptionStoppedException stopped) =>
        new($"This node stopped consuming at event {stopped.EventId}, which its build cannot read. A publication made " +
            "here is stored for nodes that can, and its outcome is not known here.", stopped);

    // The first fault wins; later failures are usually consequences of the cancellation it triggers.
    void Fail(Exception error)
    {
        Interlocked.CompareExchange(ref _fault, error, null);
        _ready.TrySetException(error);
        _stop.Cancel();
    }

    static TaskCompletionSource NewSignal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Deserializes ahead of consumption so it overlaps with the consumer's transactions. EventDeserializer copies
    // all event data (including ReadOnlyMemory<byte> fields), so the payload need not outlive the enumerator step.
    async Task ReadAsync(ChannelWriter<(ulong Offset, StoredEvent? Stored, int Size)> writer, ulong start)
    {
        try
        {
            await foreach (var record in _topic.ReadAsync(start, null, _lifetime).ConfigureAwait(false))
            {
                var size = record.Payload.Length;
                await ReserveBufferAsync(size).ConfigureAwait(false);
                // A skipped event is never deserialized: its record may be what crashes the process.
                StoredEvent? stored;
                try
                {
                    stored = _skips.ContainsKey(record.Offset + 1) ? null
                        : await _codec.DeserializeAsync(record.Payload, _lifetime).ConfigureAwait(false);
                }
                catch (Exception error) when (!_lifetime.IsCancellationRequested)
                {
                    throw new UnreadableEventException(record.Offset, error);
                }
                await writer.WriteAsync((record.Offset, stored, size), _lifetime).ConfigureAwait(false);
            }
            writer.TryComplete(new EndOfStreamException("The data topic stopped following live records."));
        }
        catch (Exception error) { writer.TryComplete(error); }
    }

    // Only the active leader records the decision. A follower retries until a leader recorded one, or stops after
    // DecisionTimeout: when the leader consumed the event, the restart restores canonical history beyond it.
    async Task<string> DecideSkipAsync(ulong eventId, string reason)
    {
        var poison = _options.Poison!;
        using var timeout = new CancellationTokenSource(poison.DecisionTimeout, _options.TimeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(_lifetime, timeout.Token);
        try
        {
            while (true)
            {
                var snapshot = await poison.Decisions.ReadAsync(linked.Token).ConfigureAwait(false);
                if (EventSkips.Parse(snapshot.Value).TryGetValue(eventId, out var decided)) return decided;
                if (await EventSkips.TryUpdateAsync(poison.Decisions, (eventId, reason), _canonicalEventId,
                        poison.DecisionRetryInterval, _options.TimeProvider, linked.Token, snapshot).ConfigureAwait(false))
                    return reason;
                await Task.Delay(poison.DecisionRetryInterval, _options.TimeProvider, linked.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (timeout.IsCancellationRequested && !_lifetime.IsCancellationRequested)
        {
            throw new TimeoutException($"No active leader recorded a skip decision for event {eventId}.");
        }
    }

    // Decisions at or below the canonical cut are never needed again. Only the leader writes; others leave them.
    async Task PruneSkipsAsync(EventPoisonOptions poison)
    {
        try
        {
            await EventSkips.TryUpdateAsync(poison.Decisions, null, _canonicalEventId, poison.DecisionRetryInterval,
                _options.TimeProvider, _lifetime).ConfigureAwait(false);
        }
        catch (IOException) { } // Best effort: a later start prunes again.
    }

    async Task CommitCursorAsync(ulong eventId)
    {
        using var transaction = await Database.StartWritingTransaction(eventId, inBatch: true).ConfigureAwait(false);
        transaction.Commit();
    }

    // An empty buffer admits any event, so one larger than BufferedBytes still progresses.
    async Task ReserveBufferAsync(int size)
    {
        while (true)
        {
            Task released;
            lock (_bufferLock)
            {
                if (_bufferedBytes == 0 || _bufferedBytes + size <= _options.BufferedBytes)
                {
                    _bufferedBytes += size;
                    return;
                }
                released = _bufferReleased.Task;
            }
            await released.WaitAsync(_lifetime).ConfigureAwait(false);
        }
    }

    void ReleaseBuffer(int size)
    {
        TaskCompletionSource released;
        lock (_bufferLock)
        {
            _bufferedBytes -= size;
            released = _bufferReleased;
            _bufferReleased = NewSignal();
        }
        released.TrySetResult();
    }

    void UpdateProgress()
    {
        if (_capture == null) return;
        var position = _capture.Completed;
        lock (_progressLock) _progress = new(_lastApplied, position.FileId, position.Offset);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
        _stop.Cancel();
        try { await _run.ConfigureAwait(false); }
        finally { _stop.Dispose(); }
    }
}
