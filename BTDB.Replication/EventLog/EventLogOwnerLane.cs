using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace BTDB.Replication.EventLog;

/// <summary>This node does not own the topic (any more); the caller must route to the current owner.</summary>
public sealed class EventLogOwnerLostException(string message) : Exception(message);

/// <summary>A publisher sequence arrived after a gap that was not filled in time; resend from the oldest outstanding.</summary>
public sealed class EventLogSequenceGapException(string message) : Exception(message);

internal sealed record EventLogCommittedBatch(ulong FirstOffset, IReadOnlyList<ReadOnlyMemory<byte>> Records,
    string TailVersion);

/// <summary>
/// The writer of one topic while this node owns it: batches submitted records into frames, appends them to the tail with
/// one ETag-conditional write per commit, rotates splits with proactive seals and resolves ambiguous writes by repeating
/// the exact write. Every write installs this lane's owner session, so the first write of a candidate is its takeover.
/// A rejected write stops the lane for good; a successor lane on another node reconciles publishers by their sessions.
/// </summary>
internal sealed class EventLogOwnerLane
{
    sealed class Pending(ulong session, ulong sequence, ReadOnlyMemory<byte> record)
    {
        public readonly ulong Session = session;
        public readonly ulong Sequence = sequence;
        public readonly ReadOnlyMemory<byte> Record = record;
        public readonly TaskCompletionSource<ulong> Completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public IDisposable? GapTimer;
    }

    sealed class SessionState(ulong committed)
    {
        public ulong Committed = committed;
        public ulong Accepted = committed;
        // Lowest sequence the publisher can still ask for, so its offset must be kept
        public ulong OldestUnresolved = committed + 1;
        public readonly Dictionary<ulong, ulong> Offsets = new();
        public readonly Queue<ulong> OffsetOrder = new();
        public readonly Dictionary<ulong, Pending> Pending = new();
        public readonly SortedDictionary<ulong, Pending> Held = new();

        public void Commit(ulong sequence, ulong offset)
        {
            Committed = Math.Max(Committed, sequence);
            Accepted = Math.Max(Accepted, sequence);
            if (Offsets.TryAdd(sequence, offset))
            {
                OffsetOrder.Enqueue(sequence);
                while (OffsetOrder.Count > RecentOffsets && OffsetOrder.Peek() < OldestUnresolved)
                    Offsets.Remove(OffsetOrder.Dequeue());
            }
        }
    }

    sealed class FencedException(bool committed) : Exception("The topic tail changed under this owner.")
    {
        public readonly bool Committed = committed;
    }

    /// <summary>A tail check in flight: numbered with the writes when dispatched, against the tail the lane held
    /// then.</summary>
    sealed class TailCheck(ulong dispatch, string version, ulong splitId, bool sealedTail)
    {
        public readonly ulong Dispatch = dispatch;
        public readonly string Version = version;
        public readonly ulong SplitId = splitId;
        public readonly bool Sealed = sealedTail;
        public readonly TaskCompletionSource Done = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    const int RecentOffsets = 4096;

    readonly IEventLogStorage _storage;
    readonly EventLogStorageReader _reader;
    readonly string _topic;
    readonly EventLogOptions _options;
    readonly IReplicationScheduler _scheduler;
    readonly int _headerLength;
    readonly object _lock = new();
    readonly Queue<Pending> _queue = new();
    readonly Dictionary<ulong, SessionState> _sessions = new();
    readonly List<TaskCompletionSource> _commitWaiters = [];
    readonly CommitLingerEstimator? _lingerEstimator;
    long _queuedCost;
    TaskCompletionSource? _batchFull;

    ulong _splitId;
    string _version;
    byte[] _content;
    ulong _next;
    int _frames;
    bool _sealed;
    bool _installed;
    bool _running;
    bool _installRequested;
    // Proofs of ownership, conditional writes and tail checks, are numbered when dispatched; a successful one
    // dispatched after a validation started proves ownership at that time.
    ulong _proofsDispatched;
    ulong _lastProof;
    TailCheck? _check;
    Exception? _stopReason;

    EventLogOwnerLane(IEventLogStorage storage, EventLogStorageReader reader, string topic, EventLogOptions options,
        IReplicationScheduler scheduler, EventLogOwner self, EventLogTail tail, bool installed)
    {
        _storage = storage;
        _reader = reader;
        _topic = topic;
        _options = options;
        _scheduler = scheduler;
        Self = self;
        _headerLength = EventLogFormat.SplitHeaderLength(topic);
        _splitId = tail.SplitId;
        _version = tail.Version;
        _content = tail.Content;
        _next = tail.NextOffset;
        _frames = tail.Object.Frames.Count;
        _sealed = tail.Sealed;
        _installed = installed;
        if (options.CommitLinger == TimeSpan.Zero && options.AdaptiveCommitLingerMax > TimeSpan.Zero)
            _lingerEstimator = new(options.AdaptiveCommitLingerMax);
    }

    public EventLogOwner Self { get; }

    /// <summary>Raised after every commit, in commit order, outside the lane's lock.</summary>
    public event Action<EventLogCommittedBatch>? Committed;

    public event Action<Exception>? Stopped;

    public bool IsStopped
    {
        get { lock (_lock) return _stopReason != null; }
    }

    public bool IsInstalled
    {
        get { lock (_lock) return _installed; }
    }

    public ulong NextOffset
    {
        get { lock (_lock) return _next; }
    }

    /// <summary>The commit window in use: fixed, or the adaptive choice.</summary>
    public TimeSpan CommitLinger
    {
        get { lock (_lock) return _lingerEstimator?.Current ?? _options.CommitLinger; }
    }

    public string TailVersion
    {
        get { lock (_lock) return _version; }
    }

    /// <summary>
    /// Prepare to own the topic from its current tail. An empty topic is created and a sealed idle tail gets its
    /// header-only successor with the inherited owner, so the returned candidate always holds a writable split. The
    /// candidate is not installed: its first write, a commit or <see cref="InstallAsync"/>, takes over.
    /// </summary>
    public static async ValueTask<EventLogOwnerLane> CreateCandidateAsync(IEventLogStorage storage,
        EventLogStorageReader reader, string topic, EventLogOptions options, IReplicationScheduler scheduler,
        EventLogOwner self, CancellationToken cancellation)
    {
        for (var attempt = 0; ; attempt++)
        {
            if (attempt == options.TakeoverAttempts * 2)
                throw new EventLogOwnerLostException($"Topic '{topic}' tail keeps changing.");
            var tail = await reader.FindTailAsync(cancellation).ConfigureAwait(false);
            if (tail == null)
            {
                var content = EventLogFormat.CreateSplit(topic, 1, 0);
                var result = await CreateOrReconcileAsync(storage, scheduler, options, EventLogFormat.SplitKey(topic, 1),
                    content, self, cancellation).ConfigureAwait(false);
                if (result != null && !await LaterSplitExistsAsync(storage, topic, 1, cancellation).ConfigureAwait(false))
                    return new(storage, reader, topic, options, scheduler, self,
                        new(1, result, content, EventLogFormat.Parse(content, topic), self), true);
                continue;
            }
            if (tail.Sealed)
            {
                var content = EventLogFormat.CreateSplit(topic, tail.SplitId + 1, tail.NextOffset);
                await CreateOrReconcileAsync(storage, scheduler, options, EventLogFormat.SplitKey(topic, tail.SplitId + 1),
                    content, tail.Owner, cancellation).ConfigureAwait(false);
                continue;
            }
            return new(storage, reader, topic, options, scheduler, self, tail, tail.Owner == self);
        }
    }

    /// <summary>Header-only create-if-absent; returns the version when this exact content exists, else null.</summary>
    static async ValueTask<string?> CreateOrReconcileAsync(IEventLogStorage storage, IReplicationScheduler scheduler,
        EventLogOptions options, string key, byte[] content, EventLogOwner? owner, CancellationToken cancellation)
    {
        while (true)
        {
            var result = await storage.WriteAsync(key, null, content, owner, null, cancellation).ConfigureAwait(false);
            if (result.Outcome == EventLogWriteOutcome.Applied) return result.Version;
            if (result.Outcome == EventLogWriteOutcome.Rejected)
            {
                var blob = await storage.ReadAsync(key, cancellation).ConfigureAwait(false);
                return blob != null && blob.Owner == owner && blob.Content.Span.SequenceEqual(content) ? blob.Version : null;
            }
            await scheduler.DelayAsync(options.AmbiguousRetryDelay, "event log create retry", cancellation)
                .ConfigureAwait(false);
        }
    }

    /// <summary>Take over now with a content-preserving owner change unless a commit already installed this lane.</summary>
    public Task InstallAsync()
    {
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        lock (_lock)
        {
            if (_stopReason != null) return Task.FromException(new EventLogOwnerLostException(_stopReason.Message));
            if (_installed) return Task.CompletedTask;
            _installRequested = true;
            _commitWaiters.Add(completion);
        }
        Kick();
        return completion.Task;
    }

    /// <summary>
    /// Accept one record of a publisher session. Sequences of a session commit in order; a repeated sequence joins its
    /// pending commit or returns its committed offset. <paramref name="oldestUnresolved"/> is the publisher's lowest
    /// sequence without a receipt; lower sequences are resolved. A lane that does not know the session derives its state
    /// from the committed frames from <paramref name="resumeFrom"/>, even for a first dispatch, which can arrive after
    /// its retry committed elsewhere; so a record is never committed twice. It reads nothing when no frame exists from
    /// there, and installs itself first when the records may have been dispatched to a predecessor. A write after the
    /// lane's snapshot fences the lane, so its snapshot is enough.
    /// </summary>
    public async ValueTask<ulong> SubmitAsync(ulong session, ulong sequence, ReadOnlyMemory<byte> record,
        ulong oldestUnresolved, bool previouslyDispatched, ulong resumeFrom, CancellationToken cancellation)
    {
        if (record.Length > _options.MaxRecordSize)
            throw new EventLogRecordTooLargeException($"Record of {record.Length} bytes exceeds {_options.MaxRecordSize}.");
        Task<ulong> task;
        while (true)
        {
            SessionState? state;
            lock (_lock)
            {
                ThrowIfStopped();
                _sessions.TryGetValue(session, out state);
                if (sequence < oldestUnresolved || oldestUnresolved == 0)
                    throw new ArgumentOutOfRangeException(nameof(oldestUnresolved));
                if (state == null && !previouslyDispatched && resumeFrom >= _next)
                {
                    state = new(oldestUnresolved - 1);
                    _sessions.Add(session, state);
                }
                if (state != null && (sequence > state.Committed || state.Offsets.ContainsKey(sequence)))
                {
                    state.OldestUnresolved = Math.Max(state.OldestUnresolved, oldestUnresolved);
                    task = AcceptLocked(state, session, sequence, record);
                    break;
                }
            }
            await ResolveSessionAsync(session, oldestUnresolved, resumeFrom, previouslyDispatched, cancellation)
                .ConfigureAwait(false);
            lock (_lock)
                if (_sessions.TryGetValue(session, out state) && sequence <= state.Committed &&
                    !state.Offsets.ContainsKey(sequence))
                    throw new EventLogSequenceGapException($"Sequence {sequence} was committed before {resumeFrom}.");
        }
        Kick();
        return await task.WaitAsync(cancellation).ConfigureAwait(false);
    }

    Task<ulong> AcceptLocked(SessionState state, ulong session, ulong sequence, ReadOnlyMemory<byte> record)
    {
        if (state.Offsets.TryGetValue(sequence, out var offset)) return Task.FromResult(offset);
        if (state.Pending.TryGetValue(sequence, out var pending)) return pending.Completion.Task;
        if (state.Held.TryGetValue(sequence, out pending)) return pending.Completion.Task;
        pending = new(session, sequence, record);
        if (sequence == state.Accepted + 1)
        {
            Enqueue(state, pending);
            while (state.Held.Remove(state.Accepted + 1, out var held))
            {
                held.GapTimer?.Dispose();
                Enqueue(state, held);
            }
        }
        else
        {
            state.Held.Add(sequence, pending);
            pending.GapTimer = _scheduler.Schedule(_options.OwnerTimeout, () =>
            {
                lock (_lock)
                    if (!state.Held.Remove(sequence)) return;
                pending.Completion.TrySetException(new EventLogSequenceGapException(
                    $"Sequence {sequence} of session {session:x} waited for a missing predecessor."));
            }, "event log sequence gap");
        }
        return pending.Completion.Task;
    }

    void Enqueue(SessionState state, Pending pending)
    {
        _lingerEstimator?.Arrival(_scheduler.Elapsed);
        state.Accepted = pending.Sequence;
        state.Pending.Add(pending.Sequence, pending);
        _queue.Enqueue(pending);
        _queuedCost += Cost(pending);
        if (_batchFull != null && BatchFullLocked()) _batchFull.TrySetResult();
    }

    async ValueTask ResolveSessionAsync(ulong session, ulong oldestUnresolved, ulong resumeFrom, bool install,
        CancellationToken cancellation)
    {
        if (install) await InstallAsync().WaitAsync(cancellation).ConfigureAwait(false);
        ulong end;
        lock (_lock) end = _next;
        var committed = oldestUnresolved - 1;
        var offsets = new List<(ulong Sequence, ulong Offset)>();
        if (resumeFrom < end)
            await foreach (var (_, frame) in _reader.ReadFramesAsync(resumeFrom, end, cancellation).ConfigureAwait(false))
            {
                var offset = frame.FirstOffset;
                foreach (var (s, q) in EventLogFormat.Transfers(frame))
                {
                    if (s == session && offset >= resumeFrom && q >= oldestUnresolved)
                    {
                        offsets.Add((q, offset));
                        committed = Math.Max(committed, q);
                    }
                    offset++;
                }
            }
        lock (_lock)
        {
            if (!_sessions.TryGetValue(session, out var state))
            {
                state = new(committed) { OldestUnresolved = oldestUnresolved };
                _sessions.Add(session, state);
            }
            foreach (var (q, offset) in offsets) state.Commit(q, offset);
        }
    }

    void ThrowIfStopped()
    {
        if (_stopReason != null) throw new EventLogOwnerLostException(_stopReason.Message);
    }

    void Kick()
    {
        lock (_lock)
        {
            if (_running || _stopReason != null || _queue.Count == 0 && !_installRequested) return;
            _running = true;
        }
        // Never run the loop on the submitting thread: with storage that completes synchronously (the file system,
        // in memory) it would run whole commits there, so a publisher could not queue its next record until the write
        // ended and every write carried one record (measured: 200 writes for 200 records, 83 records/s on macOS).
        ThreadPool.UnsafeQueueUserWorkItem(static lane => _ = lane.RunAsync(), this, preferLocal: false);
    }

    async Task RunAsync()
    {
        while (true)
        {
            TimeSpan linger;
            lock (_lock) linger = _queue.Count > 0 ? _lingerEstimator?.Current ?? _options.CommitLinger : TimeSpan.Zero;
            if (linger > TimeSpan.Zero) await LingerAsync(linger).ConfigureAwait(false);
            List<Pending>? batch;
            bool install;
            bool fillsTail;
            lock (_lock)
            {
                batch = TakeBatchLocked(out fillsTail);
                install = batch == null && _installRequested && !_installed;
                if (batch == null && !install)
                {
                    _installRequested = false;
                    CompleteWaitersLocked();
                    _running = false;
                    return;
                }
            }
            try
            {
                if (batch != null)
                {
                    var writeStarted = _scheduler.Elapsed;
                    await CommitAsync(batch, fillsTail).ConfigureAwait(false);
                    if (_lingerEstimator != null)
                        lock (_lock) _lingerEstimator.Committed(writeStarted, _scheduler.Elapsed, _queue.Count > 0);
                }
                else await SetOwnerAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                Stop(exception is FencedException ? new EventLogOwnerLostException(exception.Message) : exception,
                    exception is FencedException { Committed: true } ? null : batch, batch);
                return;
            }
        }
    }

    /// <summary>Before each write, gather records that publishers send in response to the previous commit; see
    /// <see cref="EventLogOptions.CommitLinger"/> and <see cref="EventLogOptions.AdaptiveCommitLingerMax"/>. Ends early
    /// once the queue fills the next batch.</summary>
    async Task LingerAsync(TimeSpan linger)
    {
        TaskCompletionSource full;
        lock (_lock)
        {
            if (_stopReason != null || BatchFullLocked()) return;
            _batchFull = full = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        try
        {
            if (linger >= TimeSpan.FromMilliseconds(2))
            {
                using var cancel = new CancellationTokenSource();
                var delay = _scheduler.DelayAsync(linger, "event log commit linger", cancel.Token);
                if (await Task.WhenAny(delay, full.Task).ConfigureAwait(false) != delay) cancel.Cancel();
                return;
            }
            var start = Stopwatch.GetTimestamp();
            while (Stopwatch.GetElapsedTime(start) < linger && !full.Task.IsCompleted) await Task.Yield();
        }
        finally
        {
            lock (_lock) _batchFull = null;
        }
    }

    /// <summary>
    /// The next batch, bounded by the room of an empty split. When the writable tail already holds frames and the
    /// queued records do not all fit its remaining room, the batch fills that room instead, and <paramref name="fillsTail"/>
    /// asks the commit to seal the tail in the same write. Otherwise the whole batch would go to a successor after a
    /// seal-only write, which rewrites the tail without carrying any record.
    /// </summary>
    List<Pending>? TakeBatchLocked(out bool fillsTail)
    {
        fillsTail = false;
        if (_queue.Count == 0) return null;
        var batch = new List<Pending>();
        var overhead = EventLogFormat.SealLength + EventLogFormat.FrameLength(0, 0, 0);
        var room = (long)_options.SplitCap - _headerLength - overhead;
        var tailRoom = !_sealed && _frames > 0 ? (long)_options.SplitCap - _content.Length - overhead : room;
        if (Cost(_queue.Peek()) > tailRoom) tailRoom = room; // not even one record fits: rotate as before
        long bytes = 0;
        while (_queue.Count > 0 && batch.Count < _options.MaxBatchRecords)
        {
            var cost = Cost(_queue.Peek());
            if (batch.Count > 0 && bytes + cost > tailRoom)
            {
                fillsTail = tailRoom < room;
                break;
            }
            batch.Add(_queue.Dequeue());
            _queuedCost -= cost;
            bytes += cost;
        }
        return batch;
    }

    // Conservative: a record may start its own transfer run.
    static long Cost(Pending pending) => pending.Record.Length + 4L + EventLogFormat.RunLength;

    /// <summary>The queue already fills the next batch: by record count, or by the room left in a tail holding frames
    /// (otherwise of an empty split), so waiting longer cannot add records to it.</summary>
    bool BatchFullLocked()
    {
        if (_queue.Count >= _options.MaxBatchRecords) return true;
        var overhead = EventLogFormat.SealLength + EventLogFormat.FrameLength(0, 0, 0);
        var room = !_sealed && _frames > 0
            ? (long)_options.SplitCap - _content.Length - overhead
            : (long)_options.SplitCap - _headerLength - overhead;
        return _queuedCost >= room;
    }

    static List<EventLogTransferRun> Runs(List<Pending> batch)
    {
        var runs = new List<EventLogTransferRun>();
        foreach (var pending in batch)
            if (runs.Count > 0 && runs[^1] is var last && last.Session == pending.Session &&
                last.FirstSequence + last.Count == pending.Sequence)
                runs[^1] = last with { Count = last.Count + 1 };
            else runs.Add(new(pending.Session, pending.Sequence, 1));
        return runs;
    }

    async Task CommitAsync(List<Pending> batch, bool fillsTail)
    {
        var records = new ReadOnlyMemory<byte>[batch.Count];
        long payloadBytes = 0;
        for (var i = 0; i < batch.Count; i++)
        {
            var record = batch[i].Record;
            records[i] = record;
            payloadBytes += record.Length;
        }
        var runs = Runs(batch);
        var frameLength = EventLogFormat.FrameLength(runs.Count, records.Length, payloadBytes);
        var large = _headerLength + frameLength + EventLogFormat.SealLength > _options.SplitCap;
        ulong first;
        lock (_lock) first = _next;
        byte[] frame = new byte[frameLength];
        EventLogFormat.WriteFrame(frame, first, records, runs);
        var count = (ulong)batch.Count;
        if (!_sealed)
        {
            if (!large && _content.Length + frameLength + EventLogFormat.SealLength <= _options.SplitCap)
            {
                await AppendAsync(frame, count, fillsTail || ShouldSeal(_content.Length + frameLength)).ConfigureAwait(false);
                Complete(batch, records, first);
                return;
            }
            if (_frames == 0)
            {
                await AppendAsync(frame, count, true).ConfigureAwait(false);
                Complete(batch, records, first);
                return;
            }
            try
            {
                await AppendAsync(null, 0, true).ConfigureAwait(false);
            }
            catch (FencedException)
            {
                throw new FencedException(false); // the seal-only write carried none of this batch
            }
        }
        await CreateSuccessorAsync(frame, count, large || ShouldSeal(_headerLength + frameLength)).ConfigureAwait(false);
        Complete(batch, records, first);
    }

    bool ShouldSeal(int length) => _options.SplitCap - length - EventLogFormat.SealLength < _options.SealFreeSpace;

    async Task AppendAsync(byte[]? frame, ulong count, bool seal)
    {
        var length = _content.Length + (frame?.Length ?? 0) + (seal ? EventLogFormat.SealLength : 0);
        var content = new byte[length];
        _content.CopyTo(content, 0);
        var position = _content.Length;
        var next = _next + count;
        if (frame != null)
        {
            frame.CopyTo(content, position);
            position += frame.Length;
        }
        if (seal) EventLogFormat.WriteSeal(content.AsSpan(position), next, _splitId + 1);
        var (version, dispatch) = await WriteAsync(EventLogFormat.SplitKey(_topic, _splitId), _version, content)
            .ConfigureAwait(false);
        lock (_lock)
        {
            _lastProof = dispatch;
            _content = content;
            _version = version;
            _next = next;
            if (frame != null) _frames++;
            _sealed = seal;
            _installed = true;
        }
    }

    async Task CreateSuccessorAsync(byte[] frame, ulong count, bool seal)
    {
        var id = _splitId + 1;
        var content = new byte[_headerLength + frame.Length + (seal ? EventLogFormat.SealLength : 0)];
        EventLogFormat.WriteSplitHeader(content, _topic, id, _next);
        frame.CopyTo(content, _headerLength);
        var next = _next + count;
        if (seal) EventLogFormat.WriteSeal(content.AsSpan(_headerLength + frame.Length), next, id + 1);
        var key = EventLogFormat.SplitKey(_topic, id);
        string version;
        ulong dispatch;
        try
        {
            (version, dispatch) = await WriteAsync(key, null, content).ConfigureAwait(false);
        }
        catch (FencedException fenced) when (!fenced.Committed)
        {
            // A helper or contender may have created the header-only successor first. It still carries our session
            // when nobody has taken it over, so append to it; otherwise this owner is fenced.
            var blob = await _storage.ReadAsync(key, CancellationToken.None).ConfigureAwait(false);
            var header = EventLogFormat.CreateSplit(_topic, id, _next);
            if (blob == null || blob.Owner != Self || !blob.Content.Span.SequenceEqual(header) ||
                await LaterSplitExistsAsync(_storage, _topic, id, CancellationToken.None).ConfigureAwait(false))
                throw;
            lock (_lock)
            {
                _splitId = id;
                _version = blob.Version;
                _content = header;
                _frames = 0;
                _sealed = false;
            }
            await AppendAsync(frame, count, seal).ConfigureAwait(false);
            return;
        }
        // The create may have landed late, after merging deleted a split of this name that others had filled: its
        // batch is then no part of history.
        if (await LaterSplitExistsAsync(_storage, _topic, id, CancellationToken.None).ConfigureAwait(false))
            throw new FencedException(false);
        lock (_lock)
        {
            _lastProof = dispatch;
            _splitId = id;
            _version = version;
            _content = content;
            _next = next;
            _frames = 1;
            _sealed = seal;
            _installed = true;
        }
    }

    /// <summary>
    /// A split name is free again once merging deleted the split, which needs a later split to exist, and the latest
    /// split is never deleted (Proofs/EventLogProofs/Merge.lean). So a create that lands while a later split exists
    /// reused the name of a deleted split, and what it wrote is not history.
    /// </summary>
    static async ValueTask<bool> LaterSplitExistsAsync(IEventLogStorage storage, string topic, ulong splitId,
        CancellationToken cancellation)
    {
        await foreach (var info in storage.ListAsync(topic + "/", cancellation).ConfigureAwait(false))
            if (EventLogFormat.TryParseKey(topic, info.Key, out var level, out var id) && level == 0 && id > splitId)
                return true;
        return false;
    }

    async Task SetOwnerAsync()
    {
        var key = EventLogFormat.SplitKey(_topic, _splitId);
        ulong dispatch;
        lock (_lock) dispatch = ++_proofsDispatched;
        var ambiguous = false;
        while (true)
        {
            var result = await _storage.SetOwnerAsync(key, _version, Self, CancellationToken.None).ConfigureAwait(false);
            if (result.Outcome == EventLogWriteOutcome.Applied)
            {
                lock (_lock)
                {
                    _lastProof = dispatch;
                    _version = result.Version!;
                    _installed = true;
                }
                return;
            }
            if (result.Outcome == EventLogWriteOutcome.Rejected)
            {
                if (ambiguous)
                {
                    var blob = await _storage.ReadAsync(key, CancellationToken.None).ConfigureAwait(false);
                    if (blob != null && blob.Owner == Self && blob.Content.Span.SequenceEqual(_content))
                    {
                        lock (_lock)
                        {
                            _lastProof = dispatch;
                            _version = blob.Version;
                            _installed = true;
                        }
                        return;
                    }
                }
                throw new FencedException(false);
            }
            ambiguous = true;
            await _scheduler.DelayAsync(_options.AmbiguousRetryDelay, "event log owner retry", CancellationToken.None)
                .ConfigureAwait(false);
        }
    }

    /// <summary>Repeat the exact write until resolved. A rejection after an ambiguous attempt may be our own landed
    /// write: adopt it when the object is exactly our content and session, report committed frames when our content is
    /// a prefix of a contender's version, and otherwise report that the write did not land.</summary>
    async Task<(string Version, ulong Dispatch)> WriteAsync(string key, string? expectedVersion, byte[] content)
    {
        ulong dispatch;
        lock (_lock) dispatch = ++_proofsDispatched;
        var ambiguous = false;
        while (true)
        {
            var result = await _storage.WriteAsync(key, expectedVersion, content, Self, null, CancellationToken.None)
                .ConfigureAwait(false);
            if (result.Outcome == EventLogWriteOutcome.Applied) return (result.Version!, dispatch);
            if (result.Outcome == EventLogWriteOutcome.Rejected)
            {
                if (!ambiguous) throw new FencedException(false);
                var blob = await _storage.ReadAsync(key, CancellationToken.None).ConfigureAwait(false);
                if (blob != null && blob.Owner == Self && blob.Content.Span.SequenceEqual(content))
                    return (blob.Version, dispatch);
                throw new FencedException(blob != null && blob.Content.Span.StartsWith(content));
            }
            ambiguous = true;
            await _scheduler.DelayAsync(_options.AmbiguousRetryDelay, "event log write retry", CancellationToken.None)
                .ConfigureAwait(false);
        }
    }

    void Complete(List<Pending> batch, ReadOnlyMemory<byte>[] records, ulong first)
    {
        string version;
        lock (_lock)
        {
            for (var i = 0; i < batch.Count; i++)
            {
                var pending = batch[i];
                var state = _sessions[pending.Session];
                state.Pending.Remove(pending.Sequence);
                state.Commit(pending.Sequence, first + (ulong)i);
            }
            version = _version;
            CompleteWaitersLocked();
        }
        for (var i = 0; i < batch.Count; i++) batch[i].Completion.TrySetResult(first + (ulong)i);
        Committed?.Invoke(new(first, records, version));
    }

    void CompleteWaitersLocked()
    {
        foreach (var waiter in _commitWaiters) waiter.TrySetResult();
        _commitWaiters.Clear();
    }

    /// <summary>
    /// Validate that this lane still owns the tail: a successful write dispatched after the call started, or a tail
    /// check dispatched after it that found the tail version unchanged and no successor created by anybody else. A
    /// proof dispatched earlier proves nothing: a write may have landed before another owner took over and committed.
    /// Returns the durable next offset, covering every receipt completed before the call
    /// (Proofs/EventLogProofs/Bounds.lean); a fenced lane stops and throws.
    /// <para>Concurrent calls share proofs. Under publication load every call waits for a write and reads nothing. On
    /// an idle lane one tail check runs at a time: it answers every call that started before it was dispatched, and
    /// calls that start while it runs share the next one. Without that, a burst of validations from peers asking for
    /// bounds made one storage read each.</para>
    /// </summary>
    public async ValueTask<ulong> ValidateAsync(CancellationToken cancellation)
    {
        ulong started;
        lock (_lock)
        {
            ThrowIfStopped();
            started = _proofsDispatched;
        }
        while (true)
        {
            Task wait;
            TailCheck? check = null;
            var start = false;
            lock (_lock)
            {
                ThrowIfStopped();
                if (_lastProof > started) return _next;
                if (_running)
                {
                    // A tail check cannot conclude while this lane's own write may change the version.
                    var waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _commitWaiters.Add(waiter);
                    wait = waiter.Task;
                }
                else
                {
                    if (_check == null)
                    {
                        _check = new(++_proofsDispatched, _version, _splitId, _sealed);
                        start = true;
                    }
                    check = _check;
                    wait = check.Done.Task;
                }
            }
            if (start)
                ThreadPool.UnsafeQueueUserWorkItem(static state => _ = state.Lane.CheckTailAsync(state.Check),
                    (Lane: this, Check: check!), preferLocal: false);
            try
            {
                await wait.WaitAsync(cancellation).ConfigureAwait(false);
            }
            catch (Exception) when (check != null && check.Dispatch <= started && !cancellation.IsCancellationRequested)
            {
                // A check dispatched before this call failed; the next one is this call's proof.
            }
        }
    }

    /// <summary>One shared tail check, run without any caller's execution context or cancellation. A check that takes
    /// longer than <see cref="EventLogOptions.OwnerTimeout"/> is cancelled and, like one that this lane's own write
    /// overtook, proves nothing, so waiting calls start the next one: a stuck storage request must not hold up every
    /// later validation. A storage failure fails the calls whose proof it was, as their own check did before.</summary>
    async Task CheckTailAsync(TailCheck check)
    {
        Exception? failure = null;
        var fenced = false;
        try
        {
            using var timeout = new CancellationTokenSource();
            using (_scheduler.Schedule(_options.OwnerTimeout, () => ReplicationTimeouts.Cancel(timeout),
                       "event log tail check timeout"))
            {
                if (check.Sealed)
                {
                    // A sealed split never changes again, but cleanup marks and deletes it, which changes or removes
                    // its version. Only a successor that is not this session's header-only one shows a takeover; a
                    // helper's still carries this session, and the next commit appends to it
                    // (Proofs/EventLogProofs/Chain.lean).
                    var successorKey = EventLogFormat.SplitKey(_topic, check.SplitId + 1);
                    var successor = await _storage.GetPropertiesAsync(successorKey, timeout.Token).ConfigureAwait(false);
                    fenced = successor != null && (successor.Owner != Self || successor.Length != _headerLength);
                }
                else
                {
                    var properties = await _storage.GetPropertiesAsync(EventLogFormat.SplitKey(_topic, check.SplitId),
                        timeout.Token).ConfigureAwait(false);
                    fenced = properties == null || properties.Version != check.Version;
                }
            }
            lock (_lock)
            {
                // Conclusive only while the lane still holds the tail it checked: a write of its own dispatched
                // meanwhile is a later proof, or changed the version that the check compared.
                if (_stopReason != null || _version != check.Version || _splitId != check.SplitId || _running)
                    fenced = false;
                else if (!fenced) _lastProof = Math.Max(_lastProof, check.Dispatch);
            }
        }
        catch (OperationCanceledException)
        {
            // Took longer than the owner timeout: inconclusive.
        }
        catch (Exception exception)
        {
            failure = exception;
        }
        try
        {
            if (fenced) Stop(new EventLogOwnerLostException($"Topic '{_topic}' was taken over."), null, null);
        }
        finally
        {
            lock (_lock)
                if (_check == check) _check = null;
            if (failure != null) check.Done.TrySetException(failure);
            else check.Done.TrySetResult();
        }
    }

    /// <summary>Stop the lane: pending and held records fail with <see cref="EventLogOwnerLostException"/> so publishers
    /// resubmit them to the next owner, which finds any that did commit.</summary>
    public void Stop(Exception? reason = null) =>
        Stop(reason ?? new EventLogOwnerLostException($"Owner of topic '{_topic}' stopped."), null, null);

    void Stop(Exception reason, List<Pending>? failedBatch, List<Pending>? batch)
    {
        List<Pending> failed;
        var alreadyStopped = false;
        lock (_lock)
        {
            if (_stopReason != null)
            {
                // Stopped meanwhile, as the service does when it gives up the topic or shuts down. The batch being
                // written was in neither the queue nor a session then, so its records still need their outcome.
                alreadyStopped = true;
                reason = _stopReason;
                failed = failedBatch != null ? [.. failedBatch] : [];
            }
            else
            {
                _stopReason = reason;
                failed = [.. _queue];
                _queue.Clear();
                _queuedCost = 0;
                _batchFull?.TrySetResult();
                foreach (var state in _sessions.Values)
                {
                    foreach (var held in state.Held.Values)
                    {
                        held.GapTimer?.Dispose();
                        failed.Add(held);
                    }
                    state.Held.Clear();
                    state.Pending.Clear();
                }
                if (failedBatch != null) failed.AddRange(failedBatch);
                CompleteWaitersLocked();
                _running = false;
            }
        }
        var lost = reason as EventLogOwnerLostException ?? new EventLogOwnerLostException(reason.Message);
        if (batch != null && failedBatch == null)
        {
            // The rejected write's content was found in canonical history: its records are committed.
            ulong first;
            lock (_lock) first = _next;
            for (var i = 0; i < batch.Count; i++) batch[i].Completion.TrySetResult(first + (ulong)i);
        }
        foreach (var pending in failed) pending.Completion.TrySetException(lost);
        if (alreadyStopped) return;
        Stopped?.Invoke(reason);
    }
}
