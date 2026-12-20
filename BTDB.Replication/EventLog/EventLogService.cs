using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;

namespace BTDB.Replication.EventLog;

/// <summary>
/// One node's event log: every topic publishes through its current owner, reached in process or through
/// <see cref="IEventLogPeerTransport"/>, and this node serves the topics it owns to its peers. A node publishing,
/// following live records or serving a peer takes over a topic when the topic has no owner, when the recorded owner is
/// this endpoint's previous session, when the owner said that it stops, or when the owner stayed unreachable for
/// <see cref="EventLogOptions.OwnerTimeout"/>.
/// Followers read storage only to catch up and while the owner is unreachable; live records and heartbeats come from
/// the owner, so an idle topic costs only the owner's heartbeat validation.
/// </summary>
public sealed class EventLogService : IEventLog, IEventLogPeerHandler, IAsyncDisposable
{
    readonly ConcurrentDictionary<string, EventLogTopic> _topics = new(StringComparer.Ordinal);
    readonly CancellationTokenSource _disposal = new();
    volatile bool _leaving;

    public EventLogService(IEventLogStorage storage, IEventLogPeerTransport transport, string endpoint,
        IReplicationScheduler scheduler, EventLogOptions? options = null)
    {
        Storage = storage;
        Transport = transport;
        Endpoint = endpoint;
        Scheduler = scheduler;
        Options = options ?? new EventLogOptions();
    }

    internal IEventLogStorage Storage { get; }
    internal IEventLogPeerTransport Transport { get; }
    public string Endpoint { get; }
    internal IReplicationScheduler Scheduler { get; }
    internal EventLogOptions Options { get; }
    internal CancellationToken Disposal => _disposal.Token;
    internal bool IsLeaving => _leaving;

    public IEventTopic GetTopic(string name) => Topic(name);

    internal EventLogTopic Topic(string name)
    {
        ObjectDisposedException.ThrowIf(_disposal.IsCancellationRequested, this);
        if (_topics.TryGetValue(name, out var topic)) return topic;
        EventLogFormat.ValidateTopic(name);
        Options.Validate(name);
        return _topics.GetOrAdd(name, n => new(this, n));
    }

    ValueTask<EventLogSubmitResponse> IEventLogPeerHandler.SubmitAsync(EventLogSubmitRequest request,
        CancellationToken cancellation) => Topic(request.Topic).ServeSubmitAsync(request, cancellation);

    ValueTask<EventLogBoundsResponse> IEventLogPeerHandler.GetBoundsAsync(string topic, CancellationToken cancellation) =>
        Topic(topic).ServeBoundsAsync(cancellation);

    IAsyncEnumerable<EventLogLiveMessage> IEventLogPeerHandler.SubscribeAsync(string topic, ulong from,
        CancellationToken cancellation) => Topic(topic).ServeSubscribeAsync(from, true, cancellation);

    /// <summary>The host begins to stop. Subscriptions of peers last as long as this node owns their topic, and a server
    /// that drains its requests would wait for them, so they end now and new ones are refused, with a message that lets
    /// the peers take over at once. Everything else goes on until disposal: submissions, local publishers and local
    /// readers, so what this node accepted is written and acknowledged, by its successor if that already took over.</summary>
    internal void BeginLeaving()
    {
        _leaving = true; // before the topics' locks: a subscription not ended here sees it
        foreach (var topic in _topics.Values) topic.EndPeerSubscriptions();
    }

    /// <summary>The owner session this node currently holds for a topic, if any; for diagnostics and tests.</summary>
    public bool IsOwner(string topic) => _topics.TryGetValue(topic, out var t) && t.IsOwner;

    /// <summary>The commit window this node's owner lane currently uses for a topic, or null when it does not own it;
    /// for diagnostics of <see cref="EventLogOptions.AdaptiveCommitLingerMax"/>.</summary>
    public TimeSpan? CommitLinger(string topic) => _topics.TryGetValue(topic, out var t) ? t.CommitLinger : null;

    public async ValueTask DisposeAsync()
    {
        if (_disposal.IsCancellationRequested) return;
        _disposal.Cancel();
        foreach (var topic in _topics.Values) await topic.DisposeAsync().ConfigureAwait(false);
        // _disposal stays undisposed: work still running checks its token, which a disposed source no longer gives,
        // and a source without a timer or wait handle holds nothing to release.
    }
}

internal sealed class EventLogTopic : IEventTopic, IAsyncDisposable
{
    sealed class Outstanding(ulong sequence, byte[] record)
    {
        public readonly ulong Sequence = sequence;
        public readonly byte[] Record = record;
        public readonly TaskCompletionSource<ulong> Completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool Dispatched;
        public bool InFlight;
        public ulong ResumeFrom;
    }

    sealed class Subscriber(long maximumBytes, bool isPeer)
    {
        public bool IsPeer => isPeer;

        public readonly System.Threading.Channels.Channel<EventLogLiveMessage> Channel =
            System.Threading.Channels.Channel.CreateBounded<EventLogLiveMessage>(
                new System.Threading.Channels.BoundedChannelOptions(1024) { SingleReader = true });

        long _bytes;

        static long Bytes(EventLogLiveMessage message)
        {
            long bytes = 0;
            foreach (var record in message.Records) bytes += record.Length + 16;
            return bytes;
        }

        // Overflow by count or bytes (beyond one message) completes the stream: the reader catches up from storage.
        public void Offer(EventLogLiveMessage message)
        {
            var bytes = Bytes(message);
            var queued = Interlocked.Add(ref _bytes, bytes);
            if ((queued > maximumBytes && queued > bytes) || !Channel.Writer.TryWrite(message))
                Channel.Writer.TryComplete();
        }

        public void End(EventLogLiveMessage last)
        {
            Offer(last);
            Channel.Writer.TryComplete();
        }

        public void Taken(EventLogLiveMessage message) => Interlocked.Add(ref _bytes, -Bytes(message));
    }

    readonly EventLogService _service;
    readonly EventLogStorageReader _reader;
    readonly EventLogOptions _options;
    readonly object _lock = new();
    readonly SemaphoreSlim _resolve = new(1);
    readonly ulong _session;
    readonly Queue<Outstanding> _outstanding = new();
    readonly LinkedList<EventLogCommittedBatch> _cache = new();
    readonly List<Subscriber> _subscribers = [];
    ulong _nextSequence = 1;
    bool _publishing;
    TaskCompletionSource? _publishWake;
    ulong _knownNext;
    EventLogOwnerLane? _lane;
    string? _ownerEndpoint;
    string? _suspectEndpoint;
    // The owner that said it stops. Unlike a suspect it stays one after a failed takeover, which loses only to what the
    // owner still commits, until the topic had another owner.
    string? _leavingEndpoint;
    // Ends the submissions in flight to the remote owner when this node gives it up.
    CancellationTokenSource _remoteRounds = new();
    TimeSpan? _unreachableSince;
    long _cacheBytes;
    ulong _cacheStart;
    bool _committedSinceHeartbeat;
    IDisposable? _heartbeat;
    IDisposable? _mergeTimer;
    CancellationTokenSource? _mergeCancellation;
    ulong? _mergedNext;
    DateTimeOffset? _mergeDeadline;
    ulong? _first; // the owner's first retained offset; only its own passes move it
    long _firstGeneration; // invalidations of _first, so a value listed before one is not kept
    TaskCompletionSource<ulong>? _firstListing; // listing of the first offset in flight, shared within its generation
    long _firstListingGeneration;
    // The bounds request in flight to the owner, and the next one, which calls made meanwhile wait for.
    TaskCompletionSource<EventLogBounds>? _boundsRequest;
    TaskCompletionSource<EventLogBounds>? _nextBoundsRequest;
    readonly EventLogMerger _merger;

    public EventLogTopic(EventLogService service, string name)
    {
        _service = service;
        Name = name;
        _options = service.Options;
        _session = _options.NewSessionId();
        _reader = new(service.Storage, name, _options.MergeLevels);
        _merger = new(service.Storage, name, _options, service.Scheduler);
    }

    public string Name { get; }

    public bool IsOwner
    {
        get { lock (_lock) return _lane is { IsStopped: false, IsInstalled: true }; }
    }

    internal TimeSpan? CommitLinger
    {
        get { lock (_lock) return _lane is { IsStopped: false, IsInstalled: true } lane ? lane.CommitLinger : null; }
    }

    TimeSpan Now => _service.Scheduler.Elapsed;

    // ----- Publishing -----

    public ValueTask<ulong> PublishAsync(ReadOnlyMemory<byte> record, CancellationToken cancellation = default)
    {
        if (record.Length > _options.MaxRecordSize)
            throw new EventLogRecordTooLargeException($"Record of {record.Length} bytes exceeds {_options.MaxRecordSize}.");
        var copy = record.ToArray(); // owned from here on: the caller may reuse its buffer at once
        Outstanding outstanding;
        bool start;
        TaskCompletionSource? wake;
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_service.Disposal.IsCancellationRequested, this);
            outstanding = new(_nextSequence++, copy);
            _outstanding.Enqueue(outstanding);
            start = !_publishing;
            _publishing = true;
            wake = _publishWake;
            _publishWake = null;
        }
        wake?.TrySetResult();
        if (start) _ = PublishLoopAsync();
        return new(outstanding.Completion.Task.WaitAsync(cancellation));
    }

    /// <summary>
    /// Dispatches rounds of consecutive outstanding records without waiting for earlier rounds, up to
    /// <see cref="EventLogOptions.MaxPublishRoundsInFlight"/>, so records arriving during a storage write join the next
    /// one. The owner holds a session's later sequences until their predecessors arrive, keeping call order. After a
    /// failed round only the retry of the oldest unresolved record starts until every round in flight finished: they may
    /// be held for that record, and would otherwise end only by the owner's gap timeout.
    /// </summary>
    async Task PublishLoopAsync()
    {
        var disposal = _service.Disposal;
        var rounds = new List<Task<bool>>();
        var healthy = true;
        while (true)
        {
            List<Outstanding>? round = null;
            Task? wake = null;
            lock (_lock)
            {
                if (rounds.Count == 0 && (_outstanding.Count == 0 || disposal.IsCancellationRequested))
                {
                    _publishing = false;
                    _publishWake = null;
                    break;
                }
                var mayDispatch = (healthy || OldestIsIdleLocked()) && !disposal.IsCancellationRequested &&
                                  rounds.Count < _options.MaxPublishRoundsInFlight;
                if (mayDispatch) round = TakeRoundLocked();
                if (round == null && mayDispatch)
                {
                    _publishWake = new(TaskCreationOptions.RunContinuationsAsynchronously);
                    wake = _publishWake.Task;
                }
            }
            if (round != null)
            {
                rounds.Add(RunRoundAsync(round, disposal));
                continue;
            }
            if (rounds.Count == 0)
            {
                // Unreachable while healthy: an outstanding record that is neither resolved nor in flight forms a round.
                healthy = true;
                continue;
            }
            await Task.WhenAny(wake == null ? [.. rounds] : [.. rounds, wake]).ConfigureAwait(false);
            for (var i = rounds.Count - 1; i >= 0; i--)
            {
                if (!rounds[i].IsCompleted) continue;
                if (!rounds[i].Result) healthy = false;
                rounds.RemoveAt(i);
            }
            if (rounds.Count == 0) healthy = true;
        }
        if (disposal.IsCancellationRequested) FailOutstanding(new ObjectDisposedException(nameof(EventLogService)));
    }

    /// <summary>The oldest unresolved record is not in flight, so the next round starts with it.</summary>
    bool OldestIsIdleLocked()
    {
        foreach (var item in _outstanding)
            if (!item.Completion.Task.IsCompleted) return !item.InFlight;
        return false;
    }

    /// <summary>The oldest consecutive outstanding records that are neither resolved nor in flight. A round holds at
    /// most <see cref="EventLogOptions.MaxRecordSize"/> record bytes (but always one record), so a submission to a
    /// remote owner fits the peer message limit that transports derive from it.</summary>
    List<Outstanding>? TakeRoundLocked()
    {
        List<Outstanding>? round = null;
        long bytes = 0;
        foreach (var item in _outstanding)
        {
            if (item.InFlight || item.Completion.Task.IsCompleted)
            {
                if (round != null) break;
                continue;
            }
            if (round != null && (round.Count == _options.MaxBatchRecords || item.Sequence != round[^1].Sequence + 1 ||
                                  bytes + item.Record.Length > _options.MaxRecordSize))
                break;
            round ??= [];
            item.InFlight = true;
            round.Add(item);
            bytes += item.Record.Length;
        }
        return round;
    }

    /// <summary>True when every record of the round got its offset.</summary>
    async Task<bool> RunRoundAsync(List<Outstanding> round, CancellationToken disposal)
    {
        try
        {
            var (lane, endpoint) = await ResolveOwnerAsync(true, disposal).ConfigureAwait(false);
            if (lane != null) return await SubmitLocalAsync(lane, round, disposal).ConfigureAwait(false);
            if (endpoint != null) return await SubmitRemoteAsync(endpoint, round, disposal).ConfigureAwait(false);
            await _service.Scheduler.DelayAsync(_options.ContentionBackoff, "event log owner wait", disposal)
                .ConfigureAwait(false);
            return false;
        }
        catch (OperationCanceledException) when (disposal.IsCancellationRequested)
        {
            return false;
        }
        catch (Exception)
        {
            // Storage or takeover trouble: keep the records outstanding and try again.
            try
            {
                await _service.Scheduler.DelayAsync(_options.ContentionBackoff, "event log publish retry", disposal)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            return false;
        }
        finally
        {
            lock (_lock)
                foreach (var item in round)
                    item.InFlight = false;
        }
    }

    void FailOutstanding(Exception reason)
    {
        List<Outstanding> failed;
        lock (_lock)
        {
            failed = [.. _outstanding];
            _outstanding.Clear();
        }
        foreach (var item in failed) item.Completion.TrySetException(reason);
    }

    /// <summary>
    /// Marks the round dispatched. A round counts as previously dispatched when it or any older unresolved record was
    /// dispatched before, possibly to a predecessor owner: a lane that does not know the session must then reconcile
    /// committed history from the lowest such resume offset before accepting it. The oldest unresolved sequence lets
    /// the owner hold this round until older rounds still in flight arrive.
    /// </summary>
    (bool PreviouslyDispatched, ulong ResumeFrom, ulong OldestUnresolved) PrepareRound(List<Outstanding> round)
    {
        lock (_lock)
        {
            var previously = false;
            var resumeFrom = _knownNext;
            var oldest = round[0].Sequence;
            var last = round[^1].Sequence;
            foreach (var item in _outstanding)
            {
                if (item.Sequence > last) break;
                if (item.Completion.Task.IsCompleted) continue;
                oldest = Math.Min(oldest, item.Sequence);
                if (!item.Dispatched) continue;
                previously = true;
                resumeFrom = Math.Min(resumeFrom, item.ResumeFrom);
            }
            foreach (var item in round)
            {
                if (item.Dispatched) continue;
                item.Dispatched = true;
                item.ResumeFrom = _knownNext;
            }
            return (previously, resumeFrom, oldest);
        }
    }

    void Resolve(Outstanding item, ulong offset)
    {
        item.Completion.TrySetResult(offset);
        lock (_lock)
        {
            // Pipelined rounds may resolve out of order; the queue keeps the oldest unresolved record at its head.
            while (_outstanding.TryPeek(out var head) && head.Completion.Task.IsCompleted) _outstanding.Dequeue();
            _knownNext = Math.Max(_knownNext, offset + 1);
        }
    }

    async Task<bool> SubmitLocalAsync(EventLogOwnerLane lane, List<Outstanding> round, CancellationToken cancellation)
    {
        var (previously, resumeFrom, oldest) = PrepareRound(round);
        var tasks = new Task<ulong>[round.Count];
        for (var i = 0; i < round.Count; i++)
            tasks[i] = lane.SubmitAsync(_session, round[i].Sequence, round[i].Record, oldest, previously, resumeFrom,
                cancellation).AsTask();
        for (var i = 0; i < round.Count; i++)
        {
            try
            {
                Resolve(round[i], await tasks[i].ConfigureAwait(false));
            }
            catch (EventLogOwnerLostException)
            {
                OwnerLost(lane);
                return false;
            }
            catch (EventLogSequenceGapException)
            {
                return false;
            }
        }
        return true;
    }

    async Task<bool> SubmitRemoteAsync(string endpoint, List<Outstanding> round, CancellationToken cancellation)
    {
        CancellationToken givenUp;
        lock (_lock)
        {
            if (_ownerEndpoint != endpoint) return false; // given up since it was resolved
            givenUp = _remoteRounds.Token;
        }
        var (previously, resumeFrom, oldest) = PrepareRound(round);
        var records = new ReadOnlyMemory<byte>[round.Count];
        for (var i = 0; i < round.Count; i++) records[i] = round[i].Record;
        EventLogSubmitResponse response;
        using var request = CancellationTokenSource.CreateLinkedTokenSource(cancellation, givenUp);
        try
        {
            response = await _service.Transport.SubmitAsync(endpoint,
                new(Name, _session, round[0].Sequence, oldest, previously, resumeFrom, records),
                request.Token).ConfigureAwait(false);
        }
        catch (Exception) when (givenUp.IsCancellationRequested && !cancellation.IsCancellationRequested)
        {
            return false; // Unresolved like any lost answer: the next owner reconciles it with what this one committed.
        }
        catch (Exception) when (!cancellation.IsCancellationRequested)
        {
            PeerFailed(endpoint);
            await _service.Scheduler.DelayAsync(_options.ContentionBackoff, "event log peer retry", cancellation)
                .ConfigureAwait(false);
            return false;
        }
        PeerAnswered(endpoint, response.DurableNext);
        switch (response.Status)
        {
            case EventLogSubmitStatus.Committed:
                if (response.Offsets.Count != round.Count) throw new InvalidOperationException("Wrong number of offsets.");
                for (var i = 0; i < round.Count; i++) Resolve(round[i], response.Offsets[i]);
                return true;
            case EventLogSubmitStatus.NotOwner:
                lock (_lock)
                    if (_ownerEndpoint == endpoint)
                        _ownerEndpoint = response.OwnerEndpoint == _service.Endpoint ? null : response.OwnerEndpoint;
                break;
            case EventLogSubmitStatus.SequenceGap:
                await _service.Scheduler.DelayAsync(_options.ContentionBackoff, "event log gap retry", cancellation)
                    .ConfigureAwait(false);
                break;
        }
        return false;
    }

    void PeerFailed(string endpoint)
    {
        CancellationTokenSource rounds;
        lock (_lock)
        {
            if (_ownerEndpoint != endpoint) return;
            _unreachableSince ??= Now;
            if (Now - _unreachableSince.Value < _options.OwnerTimeout) return;
            _suspectEndpoint = endpoint;
            _ownerEndpoint = null;
            _unreachableSince = null;
            rounds = TakeRemoteRoundsLocked();
        }
        rounds.Cancel();
    }

    /// <summary>The remote owner was given up, so the caller cancels the result after it releases the lock: the records in
    /// flight then go to the next owner at once. They would otherwise wait for the old one's answer, which for a node that
    /// stopped comes only when connecting to it fails, and every later record would wait for them.</summary>
    CancellationTokenSource TakeRemoteRoundsLocked()
    {
        var rounds = _remoteRounds;
        _remoteRounds = new();
        return rounds;
    }

    void PeerAnswered(string endpoint, ulong durableNext)
    {
        lock (_lock)
        {
            if (_ownerEndpoint == endpoint) _unreachableSince = null;
            _knownNext = Math.Max(_knownNext, durableNext);
        }
    }

    // ----- Ownership -----

    /// <summary>The local lane when this node owns (or is taking over) the topic, else the remote owner endpoint, or
    /// neither when there is no reachable owner and this call may not take over.</summary>
    async ValueTask<(EventLogOwnerLane? Lane, string? Endpoint)> ResolveOwnerAsync(bool mayTakeOver,
        CancellationToken cancellation)
    {
        await _resolve.WaitAsync(cancellation).ConfigureAwait(false);
        try
        {
            lock (_lock)
            {
                if (_lane is { IsStopped: false } lane) return (lane, null);
                if (_ownerEndpoint != null) return (null, _ownerEndpoint);
            }
            var tail = await _reader.FindTailAsync(cancellation).ConfigureAwait(false);
            string? suspect;
            lock (_lock)
            {
                _knownNext = Math.Max(_knownNext, tail?.NextOffset ?? 0);
                suspect = _suspectEndpoint;
                if (tail?.Owner is { } owner && owner.Endpoint != _service.Endpoint && owner.Endpoint != suspect &&
                    owner.Endpoint != _leavingEndpoint)
                {
                    _ownerEndpoint = owner.Endpoint;
                    _leavingEndpoint = null;
                    return (null, owner.Endpoint);
                }
            }
            if (!mayTakeOver) return (null, null);
            var self = new EventLogOwner(_options.NewSessionId().ToString("x16"), _service.Endpoint);
            var candidate = await EventLogOwnerLane.CreateCandidateAsync(_service.Storage, _reader, Name, _options,
                _service.Scheduler, self, cancellation).ConfigureAwait(false);
            if (Attach(candidate)) return (candidate, null);
            // Disposed meanwhile, which stopped the lane it found but cannot stop this one.
            candidate.Stop();
            return (null, null);
        }
        finally
        {
            _resolve.Release();
        }
    }

    bool Attach(EventLogOwnerLane lane)
    {
        lane.Committed += batch => OnCommitted(lane, batch);
        lane.Stopped += _ => OwnerLost(lane);
        lock (_lock)
        {
            // Disposal cancels before it takes this lock to detach the lane, so a lane attached here is detached.
            if (_service.Disposal.IsCancellationRequested) return false;
            _lane = lane;
            _ownerEndpoint = null;
            _suspectEndpoint = null;
            _unreachableSince = null;
            _cache.Clear();
            _cacheBytes = 0;
            _cacheStart = lane.NextOffset;
            _knownNext = Math.Max(_knownNext, lane.NextOffset);
            _mergeCancellation?.Cancel();
            _mergeCancellation = CancellationTokenSource.CreateLinkedTokenSource(_service.Disposal);
            _mergedNext = null;
            _mergeDeadline = null;
            _first = null;
            _firstGeneration++;
        }
        ScheduleHeartbeat(lane);
        ScheduleMerge(lane);
        return true;
    }

    void ScheduleMerge(EventLogOwnerLane lane)
    {
        if ((_options.MergeFanOut == 0 || _options.MergeLevels == 0) && _options.RetentionOf(Name).IsForever) return;
        lock (_lock)
        {
            if (_lane != lane || _mergeCancellation is not { IsCancellationRequested: false } cancellation) return;
            _mergeTimer?.Dispose();
            _mergeTimer = _service.Scheduler.Schedule(_options.MergeInterval, () => _ = MergeAsync(lane, cancellation.Token),
                "event log merge");
        }
    }

    /// <summary>One background merge and cleanup pass while this node owns the topic; appends keep priority because
    /// the pass runs separately from the lane and losing ownership cancels it. Only the owner writes the topic, so
    /// while it committed nothing since the last successful pass and no deletion deadline is due, a pass would find
    /// nothing to do and is skipped, and an idle topic is not listed.</summary>
    async Task MergeAsync(EventLogOwnerLane lane, CancellationToken cancellation)
    {
        try
        {
            var next = lane.NextOffset;
            bool idle;
            lock (_lock)
                idle = _mergedNext == next &&
                       (_mergeDeadline is not { } deadline || deadline > _options.TimeProvider.GetUtcNow());
            if (!idle && lane.IsInstalled && !lane.IsStopped)
            {
                var result = await _merger.RunPassAsync(cancellation).ConfigureAwait(false);
                lock (_lock)
                    if (_lane == lane)
                    {
                        _mergedNext = next;
                        _mergeDeadline = result.NextDeadline;
                        if (result.Marked != 0 || result.Deleted != 0)
                        {
                            _first = null;
                            _firstGeneration++;
                        }
                    }
            }
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested) { return; }
        catch (Exception) { } // storage trouble: the next pass retries
        ScheduleMerge(lane);
    }

    internal async Task<EventLogMerger.PassResult?> MergeNowAsync()
    {
        EventLogOwnerLane? lane;
        CancellationToken token;
        lock (_lock)
        {
            lane = _lane;
            token = _mergeCancellation?.Token ?? CancellationToken.None;
        }
        if (lane == null) return null;
        var result = await _merger.RunPassAsync(token).ConfigureAwait(false);
        lock (_lock)
        {
            _first = null;
            _firstGeneration++;
        }
        return result;
    }

    void OwnerLost(EventLogOwnerLane lane)
    {
        Subscriber[] subscribers;
        lock (_lock)
        {
            if (_lane != lane) return;
            _lane = null;
            if (lane.IsInstalled) _leavingEndpoint = null;
            _heartbeat?.Dispose();
            _heartbeat = null;
            _mergeTimer?.Dispose();
            _mergeCancellation?.Cancel();
            subscribers = [.. _subscribers];
            _subscribers.Clear();
            _cache.Clear();
            _cacheBytes = 0;
        }
        lane.Stop();
        foreach (var subscriber in subscribers) subscriber.End(EventLogLiveMessage.NotOwner(null));
    }

    internal void EndPeerSubscriptions()
    {
        List<Subscriber> peers;
        lock (_lock)
        {
            peers = _subscribers.FindAll(subscriber => subscriber.IsPeer);
            _subscribers.RemoveAll(subscriber => subscriber.IsPeer);
        }
        foreach (var peer in peers) peer.End(EventLogLiveMessage.NotOwner(_service.Endpoint));
    }

    void OnCommitted(EventLogOwnerLane lane, EventLogCommittedBatch batch)
    {
        Subscriber[] subscribers;
        lock (_lock)
        {
            if (_lane != lane) return;
            _committedSinceHeartbeat = true;
            _knownNext = Math.Max(_knownNext, batch.FirstOffset + (ulong)batch.Records.Count);
            _cache.AddLast(batch);
            foreach (var record in batch.Records) _cacheBytes += record.Length + 16;
            while (_cacheBytes > _options.RecentCacheBytes && _cache.First is { } first)
            {
                foreach (var record in first.Value.Records) _cacheBytes -= record.Length + 16;
                _cacheStart = first.Value.FirstOffset + (ulong)first.Value.Records.Count;
                _cache.RemoveFirst();
            }
            subscribers = [.. _subscribers];
        }
        var message = new EventLogLiveMessage(EventLogLiveKind.Batch, batch.FirstOffset, batch.Records,
            batch.TailVersion, null);
        foreach (var subscriber in subscribers) subscriber.Offer(message);
    }

    void ScheduleHeartbeat(EventLogOwnerLane lane)
    {
        lock (_lock)
        {
            if (_lane != lane || _service.Disposal.IsCancellationRequested) return;
            _heartbeat?.Dispose();
            _heartbeat = _service.Scheduler.Schedule(_options.HeartbeatInterval, () => _ = HeartbeatAsync(lane),
                "event log heartbeat");
        }
    }

    async Task HeartbeatAsync(EventLogOwnerLane lane)
    {
        bool idle;
        lock (_lock)
        {
            if (_lane != lane) return;
            idle = !_committedSinceHeartbeat;
            _committedSinceHeartbeat = false;
        }
        if (idle && lane.IsInstalled)
        {
            try
            {
                var next = await lane.ValidateAsync(_service.Disposal).ConfigureAwait(false);
                Subscriber[] subscribers;
                lock (_lock) subscribers = [.. _subscribers];
                var message = new EventLogLiveMessage(EventLogLiveKind.Heartbeat, next, [], lane.TailVersion, null);
                foreach (var subscriber in subscribers) subscriber.Offer(message);
            }
            catch (EventLogOwnerLostException)
            {
                OwnerLost(lane);
                return;
            }
            catch (Exception) when (!_service.Disposal.IsCancellationRequested)
            {
                // Storage unreachable: no validated heartbeat, so subscribers time out if this persists.
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
        ScheduleHeartbeat(lane);
    }

    // ----- Serving peers -----

    /// <summary>
    /// The lane for a peer request. Peers route here because storage or an owner hint names this endpoint, so a node
    /// without a lane and without a known owner resolves ownership itself and takes over a topic whose recorded owner is
    /// its own previous session, missing or suspected; otherwise it returns the recorded owner as the hint. Without this,
    /// an idle topic whose owner restarted at the same endpoint has no owner, and every follower polls storage.
    /// </summary>
    async ValueTask<(EventLogOwnerLane? Lane, string? Hint)> ServingLaneAsync(bool install, CancellationToken cancellation)
    {
        EventLogOwnerLane? lane;
        lock (_lock)
        {
            lane = _lane is { IsStopped: false } l ? l : null;
            if (lane == null && _ownerEndpoint != null) return (null, _ownerEndpoint);
        }
        if (lane == null)
        {
            if (_service.Disposal.IsCancellationRequested) return (null, null);
            string? endpoint;
            (lane, endpoint) = await ResolveOwnerAsync(true, cancellation).ConfigureAwait(false);
            if (lane == null) return (null, endpoint);
        }
        if (install) await lane.InstallAsync().WaitAsync(cancellation).ConfigureAwait(false);
        return (lane, null);
    }

    internal async ValueTask<EventLogSubmitResponse> ServeSubmitAsync(EventLogSubmitRequest request,
        CancellationToken cancellation)
    {
        EventLogOwnerLane? lane;
        string? hint;
        try
        {
            (lane, hint) = await ServingLaneAsync(false, cancellation).ConfigureAwait(false);
        }
        catch (EventLogOwnerLostException)
        {
            (lane, hint) = (null, null);
        }
        if (lane == null) return new(EventLogSubmitStatus.NotOwner, [], _knownNext, hint);
        var tasks = new Task<ulong>[request.Records.Count];
        for (var i = 0; i < tasks.Length; i++)
            tasks[i] = lane.SubmitAsync(request.Session, request.FirstSequence + (ulong)i, request.Records[i],
                request.OldestUnresolved, request.PreviouslyDispatched, request.ResumeFrom, cancellation).AsTask();
        var offsets = new ulong[tasks.Length];
        try
        {
            for (var i = 0; i < tasks.Length; i++) offsets[i] = await tasks[i].ConfigureAwait(false);
        }
        catch (EventLogOwnerLostException)
        {
            return new(EventLogSubmitStatus.NotOwner, [], lane.NextOffset, null);
        }
        catch (EventLogSequenceGapException)
        {
            return new(EventLogSubmitStatus.SequenceGap, [], lane.NextOffset, null);
        }
        return new(EventLogSubmitStatus.Committed, offsets, lane.NextOffset, null);
    }

    internal async ValueTask<EventLogBoundsResponse> ServeBoundsAsync(CancellationToken cancellation)
    {
        try
        {
            var (lane, hint) = await ServingLaneAsync(true, cancellation).ConfigureAwait(false);
            if (lane == null) return new(false, default, hint);
            var next = await lane.ValidateAsync(cancellation).ConfigureAwait(false);
            return new(true, new(await FirstAsync(lane, cancellation).ConfigureAwait(false), next), null);
        }
        catch (EventLogOwnerLostException)
        {
            return new(false, default, null);
        }
    }

    /// <summary>The first retained offset, cached per generation. Concurrent calls join a listing that started in the
    /// current generation: only this owner's own passes move the first offset, and they start a new generation, so such
    /// a listing is as good as the cached value. Without that, every call after a pass that marked or deleted objects
    /// listed storage itself.</summary>
    async ValueTask<ulong> FirstAsync(EventLogOwnerLane lane, CancellationToken cancellation)
    {
        TaskCompletionSource<ulong> listing;
        long generation;
        var start = false;
        lock (_lock)
        {
            if (_lane == lane && _first is { } known) return known;
            generation = _firstGeneration;
            if (_firstListing != null && _firstListingGeneration == generation) listing = _firstListing;
            else
            {
                _firstListing = listing = new(TaskCreationOptions.RunContinuationsAsynchronously);
                _firstListingGeneration = generation;
                start = true;
            }
        }
        if (start)
            ThreadPool.UnsafeQueueUserWorkItem(
                static state => _ = state.Topic.ListFirstAsync(state.Listing, state.Lane, state.Generation),
                (Topic: this, Listing: listing, Lane: lane, Generation: generation), preferLocal: false);
        return await listing.Task.WaitAsync(cancellation).ConfigureAwait(false);
    }

    /// <summary>A shared listing, run without any caller's execution context or cancellation. One that takes longer
    /// than <see cref="EventLogOptions.OwnerTimeout"/> fails, so a stuck storage request does not hold up every later
    /// call.</summary>
    async Task ListFirstAsync(TaskCompletionSource<ulong> listing, EventLogOwnerLane lane, long generation)
    {
        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(_service.Disposal);
            using var timer = _service.Scheduler.Schedule(_options.OwnerTimeout,
                () => ReplicationTimeouts.Cancel(timeout), "event log first offset timeout");
            ulong first;
            try
            {
                first = await _reader.FirstOffsetAsync(timeout.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!_service.Disposal.IsCancellationRequested)
            {
                throw new TimeoutException($"Listing topic '{Name}' took longer than the owner timeout.");
            }
            lock (_lock)
            {
                if (_lane == lane && _firstGeneration == generation) _first = first;
                if (_firstListing == listing) _firstListing = null;
            }
            listing.TrySetResult(first);
        }
        catch (Exception exception)
        {
            lock (_lock)
                if (_firstListing == listing) _firstListing = null;
            listing.TrySetException(exception);
        }
    }

    internal async IAsyncEnumerable<EventLogLiveMessage> ServeSubscribeAsync(ulong from, bool isPeer,
        [EnumeratorCancellation] CancellationToken cancellation)
    {
        Subscriber? subscriber = null;
        EventLogLiveMessage? refusal = null;
        string? hint = null;
        try
        {
            // A leaving node takes nothing over for a peer.
            if (!isPeer || !_service.IsLeaving)
                (_, hint) = await ServingLaneAsync(true, cancellation).ConfigureAwait(false);
        }
        catch (EventLogOwnerLostException) { }
        lock (_lock)
        {
            if (isPeer && _service.IsLeaving) refusal = EventLogLiveMessage.NotOwner(_service.Endpoint);
            else if (_lane is not { IsStopped: false, IsInstalled: true } lane) refusal = EventLogLiveMessage.NotOwner(hint);
            else if (from > lane.NextOffset) refusal = EventLogLiveMessage.NotOwner(null);
            else if (from < _cacheStart && from < lane.NextOffset)
                refusal = new(EventLogLiveKind.CatchUp, lane.NextOffset, [], lane.TailVersion, null);
            else
            {
                subscriber = new(_options.SubscriberBufferBytes, isPeer);
                foreach (var batch in _cache)
                    if (batch.FirstOffset + (ulong)batch.Records.Count > from)
                        subscriber.Offer(new(EventLogLiveKind.Batch, batch.FirstOffset, batch.Records, batch.TailVersion,
                            null));
                _subscribers.Add(subscriber);
            }
        }
        if (refusal != null)
        {
            yield return refusal;
            yield break;
        }
        try
        {
            await foreach (var message in subscriber!.Channel.Reader.ReadAllAsync(cancellation).ConfigureAwait(false))
            {
                subscriber.Taken(message);
                yield return message;
            }
        }
        finally
        {
            lock (_lock) _subscribers.Remove(subscriber!);
        }
    }

    // ----- Reading -----

    /// <summary>
    /// On the owner the lane shares its proofs among concurrent calls (<see cref="EventLogOwnerLane.ValidateAsync"/>).
    /// Other nodes share requests to the owner: one is in flight per topic, and a call made while it is waits for the
    /// next one, which starts when it ends and serves every call made meanwhile, so no answer predates its call. A
    /// caller that cancels stops waiting; the request goes on for the others. Without sharing, a burst of calls made
    /// one peer request each, and on an idle owner one storage read each.
    /// </summary>
    public ValueTask<EventLogBounds> GetBoundsAsync(CancellationToken cancellation = default)
    {
        TaskCompletionSource<EventLogBounds>? request = null;
        var start = false;
        lock (_lock)
        {
            ObjectDisposedException.ThrowIf(_service.Disposal.IsCancellationRequested, this);
            if (_lane is not { IsStopped: false })
            {
                if (_boundsRequest != null)
                    request = _nextBoundsRequest ??= new(TaskCreationOptions.RunContinuationsAsynchronously);
                else
                {
                    _boundsRequest = request = new(TaskCreationOptions.RunContinuationsAsynchronously);
                    start = true;
                }
            }
        }
        if (request == null) return new(RequestBoundsAsync(cancellation));
        // Requests run without the caller's execution context, which they would otherwise carry to every other caller.
        if (start)
            ThreadPool.UnsafeQueueUserWorkItem(static state => _ = state.Topic.RunBoundsRequestsAsync(state.Request),
                (Topic: this, Request: request), preferLocal: false);
        return new(request.Task.WaitAsync(cancellation));
    }

    async Task RunBoundsRequestsAsync(TaskCompletionSource<EventLogBounds> request)
    {
        var disposal = _service.Disposal;
        while (true)
        {
            try
            {
                request.TrySetResult(await RequestBoundsAsync(disposal).ConfigureAwait(false));
            }
            catch (OperationCanceledException) when (disposal.IsCancellationRequested)
            {
                request.TrySetException(new ObjectDisposedException(nameof(EventLogService)));
            }
            catch (Exception exception)
            {
                request.TrySetException(exception);
            }
            lock (_lock)
            {
                _boundsRequest = _nextBoundsRequest;
                _nextBoundsRequest = null;
                if (_boundsRequest == null) return;
                request = _boundsRequest;
            }
        }
    }

    /// <summary>Asks the owner, following its hints up to three times, and reads the storage tail when no owner
    /// answers. Each attempt ends after <see cref="EventLogOptions.OwnerTimeout"/>, and one to a remote owner also when
    /// this node gives that owner up: an owner that accepts the request and never answers would otherwise hold every
    /// call waiting for the shared request. A failed or timed-out attempt reads the storage tail, which covers every
    /// completed receipt too.</summary>
    async Task<EventLogBounds> RequestBoundsAsync(CancellationToken cancellation)
    {
        for (var attempt = 0; attempt < 3; attempt++)
        {
            var (lane, endpoint) = await ResolveOwnerAsync(false, cancellation).ConfigureAwait(false);
            if (lane == null && endpoint == null) break;
            var givenUp = CancellationToken.None;
            if (lane == null)
                lock (_lock)
                {
                    if (_ownerEndpoint != endpoint) continue; // given up since it was resolved
                    givenUp = _remoteRounds.Token;
                }
            using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellation, givenUp);
            using var timer = _service.Scheduler.Schedule(_options.OwnerTimeout,
                () => ReplicationTimeouts.Cancel(bounded), "event log bounds timeout");
            EventLogBoundsResponse response;
            try
            {
                response = lane != null
                    ? await ServeBoundsAsync(bounded.Token).ConfigureAwait(false)
                    : await _service.Transport.GetBoundsAsync(endpoint!, Name, bounded.Token).ConfigureAwait(false);
            }
            catch (Exception) when (!cancellation.IsCancellationRequested)
            {
                if (endpoint != null && !givenUp.IsCancellationRequested) PeerFailed(endpoint);
                break;
            }
            if (endpoint == null)
            {
                if (response.IsOwner) return response.Bounds;
                continue;
            }
            PeerAnswered(endpoint, response.Bounds.Next);
            if (response.IsOwner) return response.Bounds;
            lock (_lock)
                if (_ownerEndpoint == endpoint)
                    _ownerEndpoint = response.OwnerEndpoint == _service.Endpoint ? null : response.OwnerEndpoint;
        }
        // No owner answered: the storage tail covers every completed receipt.
        var tail = await _reader.FindTailAsync(cancellation).ConfigureAwait(false);
        return tail == null ? default : new(await _reader.FirstOffsetAsync(cancellation).ConfigureAwait(false), tail.NextOffset);
    }

    public async IAsyncEnumerable<EventLogRecord> ReadAsync(ulong start, ulong? end = null,
        [EnumeratorCancellation] CancellationToken cancellation = default)
    {
        if (end < start) throw new ArgumentOutOfRangeException(nameof(end));
        var bounds = await GetBoundsAsync(cancellation).ConfigureAwait(false);
        if (start < bounds.First || start > bounds.Next)
            throw new EventLogOffsetNotAvailableException(
                $"Offset {start} of topic '{Name}' is outside [{bounds.First}, {bounds.Next}].");
        var offset = start;
        var fromStorage = false;
        while (end == null || offset < end)
        {
            if (fromStorage)
            {
                // Catch up from storage only when the owner cannot serve the offset or is unreachable.
                await foreach (var record in _reader.ReadRecordsAsync(offset, end, cancellation).ConfigureAwait(false))
                {
                    if (record.Offset != offset) continue;
                    yield return record;
                    offset++;
                }
                if (offset == end) yield break;
            }
            await using var live = new LiveSubscription(this, offset, end == null, cancellation);
            var gap = false;
            while (await live.NextAsync().ConfigureAwait(false) is { } message)
            {
                if (message.Kind != EventLogLiveKind.Batch) continue;
                if (message.Offset > offset)
                {
                    gap = true;
                    break;
                }
                for (var i = 0; i < message.Records.Count; i++)
                {
                    var recordOffset = message.Offset + (ulong)i;
                    if (recordOffset < offset) continue;
                    yield return new(recordOffset, message.Records[i]);
                    offset++;
                    if (offset == end) yield break;
                }
            }
            fromStorage = gap || live.End != LiveEnd.NotOwner;
            if (live.End is LiveEnd.Unreachable or LiveEnd.NotOwner)
                await _service.Scheduler.DelayAsync(
                    live.End == LiveEnd.Unreachable ? _options.HeartbeatInterval : _options.ContentionBackoff,
                    "event log reader retry", cancellation).ConfigureAwait(false);
        }
    }

    enum LiveEnd { None, Ended, CatchUp, NotOwner, Unreachable }

    /// <summary>A live stream from the owner that ends on a gap, catch-up request, owner change, stream end, or when
    /// neither a batch nor a heartbeat arrives within <see cref="EventLogOptions.OwnerTimeout"/>.</summary>
    sealed class LiveSubscription : IAsyncDisposable
    {
        readonly EventLogTopic _topic;
        readonly ulong _from;
        readonly bool _takeOver;
        readonly CancellationToken _outer;
        CancellationTokenSource? _cts;
        IAsyncEnumerator<EventLogLiveMessage>? _enumerator;
        IDisposable? _timer;
        string? _endpoint;
        bool _done;

        public LiveSubscription(EventLogTopic topic, ulong from, bool takeOver, CancellationToken outer)
        {
            _topic = topic;
            _from = from;
            _takeOver = takeOver;
            _outer = outer;
        }

        public LiveEnd End { get; private set; }

        void Arm()
        {
            _timer?.Dispose();
            var cts = _cts!;
            _timer = _topic._service.Scheduler.Schedule(_topic._options.OwnerTimeout,
                () => ReplicationTimeouts.Cancel(cts), "event log owner timeout");
        }

        public async ValueTask<EventLogLiveMessage?> NextAsync()
        {
            if (_done) return null;
            try
            {
                if (_enumerator == null)
                {
                    var (lane, endpoint) = await _topic.ResolveOwnerAsync(_takeOver, _outer).ConfigureAwait(false);
                    _cts = CancellationTokenSource.CreateLinkedTokenSource(_outer);
                    if (lane != null)
                        _enumerator = _topic.ServeSubscribeAsync(_from, false, _cts.Token).GetAsyncEnumerator(_cts.Token);
                    else if (endpoint != null)
                    {
                        _endpoint = endpoint;
                        _enumerator = _topic._service.Transport.SubscribeAsync(endpoint, _topic.Name, _from, _cts.Token)
                            .GetAsyncEnumerator(_cts.Token);
                    }
                    else
                    {
                        End = LiveEnd.Unreachable;
                        _done = true;
                        return null;
                    }
                }
                Arm();
                if (!await _enumerator.MoveNextAsync().ConfigureAwait(false))
                {
                    End = LiveEnd.Ended;
                    _done = true;
                    return null;
                }
                var message = _enumerator.Current;
                if (_endpoint != null) _topic.PeerAnswered(_endpoint, 0);
                switch (message.Kind)
                {
                    case EventLogLiveKind.NotOwner:
                        CancellationTokenSource? rounds = null;
                        lock (_topic._lock)
                            if (_endpoint != null && _topic._ownerEndpoint == _endpoint)
                            {
                                var leaving = message.OwnerEndpoint == _endpoint;
                                if (leaving)
                                {
                                    _topic._leavingEndpoint = _endpoint;
                                    rounds = _topic.TakeRemoteRoundsLocked();
                                }
                                _topic._ownerEndpoint = leaving || message.OwnerEndpoint == _topic._service.Endpoint
                                    ? null : message.OwnerEndpoint;
                            }
                        rounds?.Cancel();
                        End = LiveEnd.NotOwner;
                        _done = true;
                        return null;
                    case EventLogLiveKind.CatchUp:
                        End = LiveEnd.CatchUp;
                        _done = true;
                        return null;
                }
                return message;
            }
            catch (Exception) when (!_outer.IsCancellationRequested)
            {
                if (_endpoint != null) _topic.PeerFailed(_endpoint);
                End = LiveEnd.Unreachable;
                _done = true;
                return null;
            }
        }

        public async ValueTask DisposeAsync()
        {
            _timer?.Dispose();
            if (_enumerator != null)
            {
                _cts?.Cancel();
                try { await _enumerator.DisposeAsync().ConfigureAwait(false); }
                catch (Exception) { }
            }
            _cts?.Dispose();
        }
    }

    public ValueTask DisposeAsync()
    {
        EventLogOwnerLane? lane;
        Subscriber[] subscribers;
        lock (_lock)
        {
            lane = _lane;
            _lane = null;
            _heartbeat?.Dispose();
            _mergeTimer?.Dispose();
            _mergeCancellation?.Cancel();
            subscribers = [.. _subscribers];
            _subscribers.Clear();
        }
        lane?.Stop();
        foreach (var subscriber in subscribers) subscriber.Channel.Writer.TryComplete();
        FailOutstanding(new ObjectDisposedException(nameof(EventLogService)));
        return ValueTask.CompletedTask;
    }
}
