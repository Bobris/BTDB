using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BTDB.Replication.EventLog;
using Xunit;
using static BTDB.Replication.Test.EventLog.EventLogTestExtensions;

namespace BTDB.Replication.Test.EventLog;

/// <summary>A node's view of the shared storage that counts its own requests.</summary>
internal sealed class CountingStorage(IEventLogStorage inner) : IEventLogStorage
{
    int _requests;
    int _lists;
    public int Requests => Volatile.Read(ref _requests);
    public int Lists => Volatile.Read(ref _lists);
    public bool Unavailable { get; set; }

    void Count()
    {
        Interlocked.Increment(ref _requests);
        if (Unavailable) throw new InvalidOperationException("Storage is unreachable from this node.");
    }

    public ValueTask<EventLogBlob?> ReadAsync(string key, CancellationToken c) { Count(); return inner.ReadAsync(key, c); }
    public ValueTask<EventLogBlobProperties?> GetPropertiesAsync(string key, CancellationToken c) { Count(); return inner.GetPropertiesAsync(key, c); }
    public ValueTask ReadRangeAsync(string key, string version, long offset, Memory<byte> destination, CancellationToken c)
    { Count(); return inner.ReadRangeAsync(key, version, offset, destination, c); }
    public ValueTask<EventLogWriteResult> WriteAsync(string key, string? expectedVersion, ReadOnlyMemory<byte> content,
        EventLogOwner? owner, string? sha256, CancellationToken c)
    { Count(); return inner.WriteAsync(key, expectedVersion, content, owner, sha256, c); }
    public ValueTask<EventLogWriteResult> SetOwnerAsync(string key, string expectedVersion, EventLogOwner owner, CancellationToken c)
    { Count(); return inner.SetOwnerAsync(key, expectedVersion, owner, c); }
    public IAsyncEnumerable<EventLogObjectInfo> ListAsync(string prefix, CancellationToken c)
    { Count(); Interlocked.Increment(ref _lists); return inner.ListAsync(prefix, c); }
    public ValueTask<string?> ScheduleDeletionAsync(string key, string version, TimeSpan delay, CancellationToken c)
    { Count(); return inner.ScheduleDeletionAsync(key, version, delay, c); }
    public ValueTask<bool> DeleteAsync(string key, string version, CancellationToken c) { Count(); return inner.DeleteAsync(key, version, c); }
}

internal sealed class EventLogCluster(IEventLogStorage? storage = null) : IAsyncDisposable
{
    public readonly IEventLogStorage Storage = storage ?? new InMemoryEventLogStorage();
    public readonly InProcessEventLogTransport Transport = new();
    public readonly Dictionary<string, (EventLogService Service, CountingStorage Storage)> Nodes = new();
    public readonly SystemReplicationScheduler Scheduler = new();

    public static EventLogOptions FastOptions => new()
    {
        SplitCap = 4096, SealFreeSpace = 512, HeartbeatInterval = TimeSpan.FromMilliseconds(40),
        OwnerTimeout = TimeSpan.FromMilliseconds(250), ContentionBackoff = TimeSpan.FromMilliseconds(15),
        AmbiguousRetryDelay = TimeSpan.FromMilliseconds(5)
    };

    public EventLogService Start(string name, EventLogOptions? options = null)
    {
        var storage = new CountingStorage(Storage);
        var service = new EventLogService(storage, Transport.From(name), name, Scheduler, options ?? FastOptions);
        Transport.Register(name, service);
        Nodes[name] = (service, storage);
        return service;
    }

    public EventLogService this[string name] => Nodes[name].Service;

    public async Task Stop(string name)
    {
        Transport.Partition(name);
        await Nodes[name].Service.DisposeAsync();
        Nodes.Remove(name);
        Transport.Heal(name);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var (service, _) in Nodes.Values) await service.DisposeAsync();
    }
}

public class EventLogServiceTest
{
    const string Topic = "events";
    static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);

    static async Task<List<EventLogRecord>> Collect(IEventTopic topic, ulong start, ulong end)
    {
        var result = new List<EventLogRecord>();
        await foreach (var record in topic.ReadAsync(start, end).WithCancellation(new CancellationTokenSource(Timeout).Token))
            result.Add(new(record.Offset, record.Payload.ToArray()));
        return result;
    }

    static async Task<ulong> Publish(EventLogService node, int value) =>
        await node.GetTopic(Topic).PublishAsync(Bytes(value)).AsTask().WaitAsync(Timeout);

    [Fact]
    public async Task PublicationsFromAllNodesGetUniqueContiguousOffsets()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        var c = cluster.Start("c");
        Assert.Equal(0ul, await Publish(a, 0));
        Assert.True(a.IsOwner(Topic));
        var tasks = new List<Task<ulong>>();
        for (var i = 1; i < 60; i++) tasks.Add(Publish(new[] { a, b, c }[i % 3], i));
        var offsets = await Task.WhenAll(tasks);
        Assert.Equal(Enumerable.Range(1, 59).Select(i => (ulong)i), offsets.OrderBy(o => o));
        Assert.False(b.IsOwner(Topic) || c.IsOwner(Topic));
        var records = await Collect(c.GetTopic(Topic), 0, 60);
        Assert.Equal(Enumerable.Range(0, 60).Select(i => (ulong)i), records.Select(r => r.Offset));
        for (var i = 0; i < 60; i++) Assert.Equal(Bytes((int)offsets.Prepend(0ul).ToList().IndexOf((ulong)i)), records[i].Payload.ToArray());
    }

    [Fact]
    public async Task PipelinedPublicationsOfOneNodeCommitInCallOrder()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        await Publish(a, -1);
        var topic = b.GetTopic(Topic);
        var tasks = Enumerable.Range(0, 200).Select(i => topic.PublishAsync(Bytes(i)).AsTask()).ToArray();
        var offsets = await Task.WhenAll(tasks).WaitAsync(Timeout);
        Assert.Equal(offsets.OrderBy(o => o), offsets);
    }

    /// <summary>Owner-side view of peer requests: counts submissions and bounds requests, can lose a submission or its
    /// response, and can hold a bounds answer after the owner computed it.</summary>
    sealed class PeerInterceptor(IEventLogPeerHandler inner) : IEventLogPeerHandler
    {
        int _submits;
        int _boundsRequests;
        public int Submits => Volatile.Read(ref _submits);
        public int BoundsRequests => Volatile.Read(ref _boundsRequests);
        /// <summary>Awaited with the request's cancellation after the owner computed the answer of a bounds request
        /// (numbered from 1), before it is returned.</summary>
        public Func<int, CancellationToken, Task>? HoldBoundsAnswer;
        public Func<int, SubmitLoss>? Loss;
        public bool IgnoreCancellation;
        public readonly ConcurrentQueue<EventLogSubmitRequest> Requests = new();

        public async ValueTask<EventLogSubmitResponse> SubmitAsync(EventLogSubmitRequest request,
            CancellationToken cancellation)
        {
            Requests.Enqueue(request);
            var index = Interlocked.Increment(ref _submits);
            var loss = Loss?.Invoke(index) ?? SubmitLoss.None;
            if (loss == SubmitLoss.Request) throw new PeerUnavailableException("lost request");
            if (loss == SubmitLoss.Connecting) await Task.Delay(System.Threading.Timeout.Infinite, cancellation);
            var response = await inner.SubmitAsync(request, IgnoreCancellation ? default : cancellation);
            if (loss == SubmitLoss.Response) throw new PeerUnavailableException("lost response");
            return response;
        }

        public async ValueTask<EventLogBoundsResponse> GetBoundsAsync(string topic, CancellationToken cancellation)
        {
            var index = Interlocked.Increment(ref _boundsRequests);
            var response = await inner.GetBoundsAsync(topic, cancellation);
            if (HoldBoundsAnswer is { } hold) await hold(index, cancellation);
            return response;
        }

        public IAsyncEnumerable<EventLogLiveMessage> SubscribeAsync(string topic, ulong from,
            CancellationToken cancellation) => inner.SubscribeAsync(topic, from, cancellation);
    }

    /// <summary>Connecting neither succeeds nor fails before the caller gives up.</summary>
    public enum SubmitLoss { None, Request, Response, Connecting }

    static (EventLogService Owner, EventLogService Follower, PeerInterceptor Interceptor) StartPair(
        IEventLogStorage storage, EventLogOptions options)
    {
        var transport = new InProcessEventLogTransport();
        var scheduler = new SystemReplicationScheduler();
        var owner = new EventLogService(storage, transport.From("a"), "a", scheduler, options);
        var interceptor = new PeerInterceptor(owner);
        transport.Register("a", interceptor);
        var follower = new EventLogService(storage, transport.From("b"), "b", scheduler, options);
        transport.Register("b", follower);
        return (owner, follower, interceptor);
    }

    [Fact]
    public async Task FollowerDispatchesRecordsWhileTheOwnerWriteIsInFlight()
    {
        var storage = new FaultyEventLogStorage();
        var (a, b, interceptor) = StartPair(storage, EventLogCluster.FastOptions);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, -1);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BeforeMutation = operation =>
        {
            if (operation.Kind != "write") return default;
            writing.TrySetResult();
            return new(gate.Task);
        };
        var first = Publish(b, 1);
        await writing.Task.WaitAsync(Timeout);
        var second = Publish(b, 2);
        // The second record reaches the owner while the first one's storage write is still blocked.
        var deadline = DateTime.UtcNow + Timeout;
        while (interceptor.Submits < 2 && DateTime.UtcNow < deadline) await Task.Delay(5);
        Assert.Equal(2, interceptor.Submits);
        Assert.False(first.IsCompleted);
        gate.SetResult();
        var offsets = await Task.WhenAll(first, second);
        Assert.Equal(new[] { 1ul, 2ul }, offsets);
    }

    [Fact]
    public async Task RemoteRoundsCarryAtMostMaxRecordSizeBytes()
    {
        var storage = new FaultyEventLogStorage();
        var options = EventLogCluster.FastOptions with { MaxRecordSize = 100, MaxPublishRoundsInFlight = 1 };
        var (a, b, interceptor) = StartPair(storage, options);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, -1);
        // Hold the owner's writes so the follower's records queue up behind its single in-flight round.
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BeforeMutation = operation => operation.Kind == "write" ? new(gate.Task) : default;
        var topic = b.GetTopic(Topic);
        var publishing = Enumerable.Range(0, 40).Select(i => topic.PublishAsync(new byte[40]).AsTask()).ToArray();
        var deadline = DateTime.UtcNow + Timeout;
        while (interceptor.Submits < 1 && DateTime.UtcNow < deadline) await Task.Delay(5);
        gate.SetResult();
        var offsets = await Task.WhenAll(publishing).WaitAsync(Timeout);
        Assert.Equal(Enumerable.Range(1, 40).Select(i => (ulong)i), offsets);
        var rounds = interceptor.Requests.ToArray();
        Assert.All(rounds, r => Assert.True(r.Records.Sum(record => record.Length) <= 100));
        Assert.Contains(rounds, r => r.Records.Count == 2); // records still share rounds up to the limit
    }

    [Theory]
    [InlineData(SubmitLoss.Request)]
    [InlineData(SubmitLoss.Response)]
    public async Task PipelinedRoundsSurviveALostSubmissionExactlyOnceInCallOrder(SubmitLoss loss)
    {
        var storage = new InMemoryEventLogStorage();
        var (a, b, interceptor) = StartPair(storage, EventLogCluster.FastOptions);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, -1);
        interceptor.Loss = index => index == 2 ? loss : SubmitLoss.None;
        var topic = b.GetTopic(Topic);
        var tasks = new List<Task<ulong>>();
        for (var i = 0; i < 300; i++)
        {
            tasks.Add(topic.PublishAsync(Bytes(i)).AsTask());
            if (i % 30 == 0) await Task.Delay(1); // spread the calls over several pipelined rounds
        }
        var offsets = await Task.WhenAll(tasks).WaitAsync(Timeout);
        Assert.True(interceptor.Submits > 2);
        Assert.Equal(offsets.OrderBy(o => o), offsets);
        var records = await new EventLogStorageReader(storage, Topic).ReadAllAsync();
        Assert.Equal(Enumerable.Range(-1, 301).Select(i => Bytes(i)), records.Select(r => r.Payload.ToArray()));
        Assert.Equal(Enumerable.Range(0, 300).Select(i => (ulong)i + 1), offsets);
    }

    [Fact]
    public async Task SubscriberFallingBehindByBytesIsDisconnected()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a", EventLogCluster.FastOptions with { SubscriberBufferBytes = 1000 });
        await Publish(a, 0);
        await using var live = ((IEventLogPeerHandler)a).SubscribeAsync(Topic, 1, CancellationToken.None)
            .GetAsyncEnumerator();
        var first = live.MoveNextAsync().AsTask(); // registers the subscriber and takes the first message
        var topic = a.GetTopic(Topic);
        // A message above the limit still fits an empty queue.
        await topic.PublishAsync(new byte[5000]).AsTask().WaitAsync(Timeout);
        Assert.True(await first.WaitAsync(Timeout));
        var offsets = new List<ulong>(live.Current.Kind == EventLogLiveKind.Batch ? [live.Current.Offset] : []);
        // Three queued 300-byte records fit 1000 bytes; the fourth disconnects the subscriber.
        for (var i = 0; i < 4; i++) await topic.PublishAsync(new byte[300]).AsTask().WaitAsync(Timeout);
        while (await live.MoveNextAsync().AsTask().WaitAsync(Timeout))
            if (live.Current.Kind == EventLogLiveKind.Batch) offsets.Add(live.Current.Offset);
        Assert.Equal([1ul, 2, 3, 4], offsets);
    }

    [Fact]
    public async Task FollowerReceivesLiveRecordsWithoutReadingStorage()
    {
        await using var cluster = new EventLogCluster();
        // No owner change is under test: a scheduling stall longer than the fast 250 ms timeout would end the live
        // subscription and correctly make the follower catch up from storage.
        var options = EventLogCluster.FastOptions with { OwnerTimeout = TimeSpan.FromSeconds(10) };
        var a = cluster.Start("a", options);
        var b = cluster.Start("b", options);
        await Publish(a, 0);
        var topic = b.GetTopic(Topic);
        var bounds = await topic.GetBoundsAsync();
        Assert.Equal(new EventLogBounds(0, 1), bounds);
        using var cancel = new CancellationTokenSource(Timeout);
        var received = new List<ulong>();
        var reading = Task.Run(async () =>
        {
            await foreach (var record in topic.ReadAsync(1, 41, cancel.Token)) received.Add(record.Offset);
        });
        await Task.Delay(100);
        var before = cluster.Nodes["b"].Storage.Requests;
        for (var i = 1; i <= 40; i++) await Publish(i % 2 == 0 ? a : b, i);
        await Task.Delay(200); // idle heartbeats
        await reading.WaitAsync(Timeout);
        Assert.Equal(Enumerable.Range(1, 40).Select(i => (ulong)i), received);
        Assert.Equal(before, cluster.Nodes["b"].Storage.Requests);
    }

    [Fact]
    public async Task UnreachableOwnerIsTakenOverAndEveryRecordCommitsOnce()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        for (var i = 0; i < 5; i++) await Publish(a, i);
        cluster.Transport.Partition("a");
        var offsets = new List<ulong>();
        for (var i = 5; i < 10; i++) offsets.Add(await Publish(b, i));
        Assert.Equal([5ul, 6, 7, 8, 9], offsets);
        Assert.True(b.IsOwner(Topic));
        cluster.Transport.Heal("a");
        // The deposed owner is fenced on its next write and forwards to the new owner.
        Assert.Equal(10ul, await Publish(a, 10));
        Assert.False(a.IsOwner(Topic));
        var records = await new EventLogStorageReader(cluster.Storage, Topic).ReadAllAsync();
        Assert.Equal(Enumerable.Range(0, 11).Select(i => Bytes(i)), records.Select(r => r.Payload.ToArray()));
    }

    // Far above what the tests of a leaving owner allow, so no takeover in them comes from the timeout.
    static EventLogOptions LeavingOptions => EventLogCluster.FastOptions with { OwnerTimeout = TimeSpan.FromSeconds(15) };
    static readonly TimeSpan AtOnce = TimeSpan.FromSeconds(5);

    static Task Follow(EventLogService node, ulong from, ConcurrentQueue<int> received, CancellationToken cancellation) =>
        Task.Run(async () =>
        {
            await foreach (var record in node.GetTopic(Topic).ReadAsync(from, null, cancellation))
                received.Enqueue(BitConverter.ToInt32(record.Payload.Span));
        });

    static async Task Until(Func<bool> condition, TimeSpan within, string what)
    {
        var deadline = DateTime.UtcNow + within;
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, $"Not in time: {what}.");
            await Task.Delay(5);
        }
    }

    [Fact]
    public async Task LeavingOwnerIsTakenOverAtOnceAndWhatItAcceptedCommitsOnce()
    {
        var storage = new FaultyEventLogStorage();
        var transport = new InProcessEventLogTransport();
        var scheduler = new SystemReplicationScheduler();
        await using var a = new EventLogService(storage, transport.From("a"), "a", scheduler, LeavingOptions);
        await using var b = new EventLogService(storage, transport.From("b"), "b", scheduler, LeavingOptions);
        var submits = new PeerInterceptor(a);
        transport.Register("a", submits);
        transport.Register("b", b);
        await Publish(a, 0);
        using var cancel = new CancellationTokenSource();
        var onA = new ConcurrentQueue<int>();
        var onB = new ConcurrentQueue<int>();
        var following = new[] { Follow(a, 0, onA, cancel.Token), Follow(b, 0, onB, cancel.Token) };
        await Until(() => onA.Count == 1 && onB.Count == 1, Timeout, "both nodes follow");

        // The owner accepted a record of its own and one of its peer, and its write is in flight when it begins to stop.
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BeforeMutation = operation => operation.Kind == "write" ? new(gate.Task) : default;
        var accepted = new[] { Publish(a, 1), Publish(b, 2) };
        await Until(() => submits.Submits == 1, Timeout, "the peer's submission");
        a.BeginLeaving();
        transport.Unregister("a");
        await Until(() => b.IsOwner(Topic), AtOnce, "the takeover");
        storage.BeforeMutation = null;
        gate.SetResult();
        await Task.WhenAll(accepted).WaitAsync(AtOnce);

        // The leaving node still publishes and follows, now through its successor.
        await Publish(a, 3).WaitAsync(AtOnce);
        await Publish(b, 4).WaitAsync(AtOnce);
        await Until(() => onA.Count == 5 && onB.Count == 5, AtOnce, "every record on both nodes");
        Assert.Equal(Enumerable.Range(0, 5), onA.Order());
        Assert.Equal(onA, onB);
        var records = await new EventLogStorageReader(storage, Topic).ReadAllAsync();
        Assert.Equal(onA, records.Select(r => BitConverter.ToInt32(r.Payload.Span)));
        cancel.Cancel();
        foreach (var task in following) await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
    }

    /// <summary>The leaving owner goes on committing what it accepted, so the first takeover can lose. The peer must not
    /// then follow that owner again: it accepts no connection, which takes the whole owner timeout to find out.</summary>
    [Fact]
    public async Task TakeoverThatLosesToTheLeavingOwnersLastWriteIsRepeatedAtOnce()
    {
        var storage = new FaultyEventLogStorage();
        var transport = new InProcessEventLogTransport();
        var scheduler = new SystemReplicationScheduler();
        await using var a = new EventLogService(storage, transport.From("a"), "a", scheduler, LeavingOptions);
        await using var b = new EventLogService(storage, transport.From("b"), "b", scheduler, LeavingOptions);
        transport.Register("a", a);
        transport.Register("b", b);
        await Publish(a, 0);
        using var cancel = new CancellationTokenSource();
        var onB = new ConcurrentQueue<int>();
        var following = Follow(b, 0, onB, cancel.Token);
        await Until(() => onB.Count == 1, Timeout, "the peer follows");

        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var takingOver = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BeforeMutation = operation =>
        {
            if (operation.Kind == "write") return default;
            takingOver.TrySetResult();
            return new(gate.Task);
        };
        a.BeginLeaving();
        transport.Unregister("a");
        await takingOver.Task.WaitAsync(AtOnce);
        Assert.Equal(1ul, await Publish(a, 1));
        gate.SetResult();
        await Until(() => b.IsOwner(Topic), AtOnce, "the repeated takeover");
        Assert.Equal(2ul, await Publish(b, 2).WaitAsync(AtOnce));
        await Until(() => onB.Count == 3, AtOnce, "every record on the peer");
        Assert.Equal([0, 1, 2], onB);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => following);
    }

    /// <summary>Connecting to a node that stopped can take seconds to fail. The records sent to it meanwhile go to its
    /// successor as soon as this node knows that it left or gave it up, not when their requests end.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RecordsOnTheirWayToAnOwnerThatIsGoneDoNotWaitForTheirRequests(bool saysGoodbye)
    {
        var storage = new FaultyEventLogStorage();
        var options = saysGoodbye ? LeavingOptions : EventLogCluster.FastOptions;
        var (a, b, interceptor) = StartPair(storage, options);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, 0);
        using var cancel = new CancellationTokenSource();
        var onB = new ConcurrentQueue<int>();
        var following = Follow(b, 0, onB, cancel.Token);
        await Until(() => onB.Count == 1, Timeout, "the peer follows");

        interceptor.Loss = _ => SubmitLoss.Connecting;
        var published = new List<Task<ulong>>();
        for (var i = 1; i <= 3; i++)
        {
            published.Add(Publish(b, i));
            await Until(() => interceptor.Submits == published.Count, Timeout, "the submission to the old owner");
        }
        if (saysGoodbye) a.BeginLeaving();
        else await a.DisposeAsync();
        var offsets = await Task.WhenAll(published).WaitAsync(AtOnce);
        Assert.Equal([1ul, 2ul, 3ul], offsets);
        await Until(() => onB.Count == 4, AtOnce, "every record on the peer");
        Assert.Equal([0, 1, 2, 3], onB);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => following);
    }

    /// <summary>A record published after the takeover reaches the new owner before the retry of one that the old owner
    /// did not commit. The new owner holds it for that predecessor, so the retry must not wait for it in turn.</summary>
    [Fact]
    public async Task RetryAfterATakeoverDoesNotWaitForTheRecordsHeldForIt()
    {
        var storage = new FaultyEventLogStorage();
        var (a, b, interceptor) = StartPair(storage, LeavingOptions);
        interceptor.IgnoreCancellation = true; // the first record's request outlives the takeover
        await using var _ = a;
        await using var __ = b;
        await Publish(a, 0);
        using var cancel = new CancellationTokenSource();
        var onB = new ConcurrentQueue<int>();
        var following = Follow(b, 0, onB, cancel.Token);
        await Until(() => onB.Count == 1, Timeout, "the peer follows");

        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BeforeMutation = operation => operation.Kind == "write" ? new(gate.Task) : default;
        var first = Publish(b, 1);
        await Until(() => interceptor.Submits == 1, Timeout, "the submission to the old owner");
        a.BeginLeaving();
        await Until(() => b.IsOwner(Topic), AtOnce, "the takeover");
        var second = Publish(b, 2);
        await Task.Delay(100); // it reaches the new owner, which waits for the first one
        Assert.False(second.IsCompleted);
        gate.SetResult(); // the old owner's write is rejected now
        var offsets = await Task.WhenAll(first, second).WaitAsync(AtOnce);
        Assert.Equal([1ul, 2ul], offsets);
        await Until(() => onB.Count == 3, AtOnce, "every record on the peer");
        Assert.Equal([0, 1, 2], onB);
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => following);
    }

    [Fact]
    public async Task LeavingNodeServesNoNewSubscriptionAndTakesNothingOverForAPeer()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        await Publish(a, 0);
        a.BeginLeaving();
        foreach (var topic in new[] { Topic, "without-owner" })
        {
            var messages = new List<EventLogLiveMessage>();
            await foreach (var message in ((IEventLogPeerHandler)a).SubscribeAsync(topic, 0, CancellationToken.None))
                messages.Add(message);
            var only = Assert.Single(messages);
            Assert.Equal((EventLogLiveKind.NotOwner, "a"), (only.Kind, only.OwnerEndpoint));
        }
        Assert.False(a.IsOwner("without-owner"));
        Assert.Single(await Collect(a.GetTopic(Topic), 0, 1)); // its own readers go on
    }

    [Fact]
    public async Task IdleDeposedOwnerAndItsSubscribersDiscoverTheTakeover()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        var c = cluster.Start("c");
        await Publish(a, 0);
        using var cancel = new CancellationTokenSource(Timeout);
        var received = new List<ulong>();
        var reading = Task.Run(async () =>
        {
            await foreach (var record in c.GetTopic(Topic).ReadAsync(1, 3, cancel.Token)) received.Add(record.Offset);
        });
        await Task.Delay(100);
        // B takes over while A stays alive and idle: only A's heartbeat validation can notice.
        var lane = await EventLogOwnerLane.CreateCandidateAsync(cluster.Storage, new(cluster.Storage, Topic), Topic,
            EventLogCluster.FastOptions, cluster.Scheduler, new("manual", "b"), CancellationToken.None);
        await lane.InstallAsync();
        await Task.Delay(300);
        Assert.False(a.IsOwner(Topic));
        lane.Stop();
        Assert.Equal(1ul, await Publish(b, 1));
        Assert.Equal(2ul, await Publish(a, 2));
        await reading.WaitAsync(Timeout);
        Assert.Equal([1ul, 2], received);
    }

    [Fact]
    public async Task BoundsFromAFollowerCoverEveryCompletedReceipt()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        Assert.Equal(new EventLogBounds(0, 0), await b.GetTopic(Topic).GetBoundsAsync());
        for (var i = 0; i < 7; i++)
        {
            var offset = await Publish(i % 2 == 0 ? a : b, i);
            Assert.Equal(offset + 1, (await b.GetTopic(Topic).GetBoundsAsync()).Next);
        }
        cluster.Transport.Partition("a");
        Assert.Equal(7ul, (await b.GetTopic(Topic).GetBoundsAsync()).Next); // storage fallback
    }

    /// <summary>Holds the owner's answer to the first bounds request until the returned gate opens.</summary>
    static (TaskCompletionSource Held, TaskCompletionSource Gate) HoldFirstBoundsAnswer(PeerInterceptor interceptor)
    {
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        interceptor.HoldBoundsAnswer = (index, _) =>
        {
            if (index != 1) return Task.CompletedTask;
            held.SetResult();
            return gate.Task;
        };
        return (held, gate);
    }

    /// <summary>Before, every call on a node that does not own the topic made its own request to the owner.</summary>
    [Fact]
    public async Task ConcurrentBoundsOnAFollowerShareOneRequest()
    {
        var (a, b, interceptor) = StartPair(new InMemoryEventLogStorage(), LeavingOptions);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, 0);
        var (held, gate) = HoldFirstBoundsAnswer(interceptor);
        var topic = b.GetTopic(Topic);
        var first = topic.GetBoundsAsync().AsTask();
        await held.Task.WaitAsync(Timeout);
        var later = Enumerable.Range(0, 200).Select(_ => topic.GetBoundsAsync().AsTask()).ToArray();
        gate.SetResult();
        Assert.Equal(new EventLogBounds(0, 1), await first.WaitAsync(Timeout));
        Assert.All(await Task.WhenAll(later).WaitAsync(Timeout), bounds => Assert.Equal(new EventLogBounds(0, 1), bounds));
        Assert.Equal(2, interceptor.BoundsRequests);
    }

    /// <summary>A call made while a request is in flight must not take its answer, which the owner may have computed
    /// before the call started.</summary>
    [Fact]
    public async Task BoundsArrivingDuringARequestJoinTheNextOne()
    {
        var (a, b, interceptor) = StartPair(new InMemoryEventLogStorage(), LeavingOptions);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, 0);
        var (held, gate) = HoldFirstBoundsAnswer(interceptor);
        var topic = b.GetTopic(Topic);
        var first = topic.GetBoundsAsync().AsTask();
        await held.Task.WaitAsync(Timeout);
        Assert.Equal(1ul, await Publish(a, 1));
        var second = topic.GetBoundsAsync().AsTask();
        gate.SetResult();
        Assert.Equal(1ul, (await first.WaitAsync(Timeout)).Next);
        Assert.Equal(2ul, (await second.WaitAsync(Timeout)).Next);
        Assert.Equal(2, interceptor.BoundsRequests);
    }

    [Fact]
    public async Task CancellingOneCallerLeavesTheSharedRequestToTheOthers()
    {
        var (a, b, interceptor) = StartPair(new InMemoryEventLogStorage(), LeavingOptions);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, 0);
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool? cancelledAtRelease = null;
        interceptor.HoldBoundsAnswer = async (index, cancellation) =>
        {
            if (index != 1) return;
            held.SetResult();
            await gate.Task;
            cancelledAtRelease = cancellation.IsCancellationRequested;
        };
        var topic = b.GetTopic(Topic);
        using var cancel = new CancellationTokenSource();
        var cancelled = topic.GetBoundsAsync(cancel.Token).AsTask();
        await held.Task.WaitAsync(Timeout);
        var others = Enumerable.Range(0, 3).Select(_ => topic.GetBoundsAsync().AsTask()).ToArray();
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled.WaitAsync(Timeout));
        gate.SetResult();
        Assert.All(await Task.WhenAll(others).WaitAsync(Timeout), bounds => Assert.Equal(new EventLogBounds(0, 1), bounds));
        Assert.False(cancelledAtRelease);
        Assert.Equal(2, interceptor.BoundsRequests);
    }

    /// <summary>An owner that accepts a bounds request and never answers held the caller until it gave up; with shared
    /// requests it would hold every later call on the node.</summary>
    [Fact]
    public async Task ABoundsRequestToAHungOwnerEndsAndFallsBackToStorage()
    {
        var (a, b, interceptor) = StartPair(new InMemoryEventLogStorage(), EventLogCluster.FastOptions);
        await using var _ = a;
        await using var __ = b;
        await Publish(a, 0);
        interceptor.HoldBoundsAnswer = (_, cancellation) => Task.Delay(System.Threading.Timeout.Infinite, cancellation);
        var topic = b.GetTopic(Topic);
        var first = topic.GetBoundsAsync().AsTask();
        await Until(() => interceptor.BoundsRequests == 1, Timeout, "the request to the owner");
        var second = topic.GetBoundsAsync().AsTask();
        Assert.Equal(new EventLogBounds(0, 1), await first.WaitAsync(AtOnce));
        Assert.Equal(new EventLogBounds(0, 1), await second.WaitAsync(AtOnce));
        Assert.Equal(new EventLogBounds(0, 1), await topic.GetBoundsAsync().AsTask().WaitAsync(AtOnce));
    }

    /// <summary>B takes the topic over from A while only they cannot reach each other. C still follows A, which must
    /// prove its ownership before it answers: its memory misses what B committed.</summary>
    [Fact]
    public async Task ADeposedOwnerReachableByTheCallerNeverAnswersFromMemory()
    {
        await using var cluster = new EventLogCluster();
        // A has no heartbeat in time to notice the takeover, and waits long for its peers.
        var a = cluster.Start("a", EventLogCluster.FastOptions with
        {
            HeartbeatInterval = TimeSpan.FromSeconds(10), OwnerTimeout = TimeSpan.FromSeconds(30)
        });
        var b = cluster.Start("b");
        var c = cluster.Start("c");
        await Publish(a, 0);
        Assert.Equal(1ul, (await c.GetTopic(Topic).GetBoundsAsync()).Next);
        cluster.Transport.Cut("a", "b");
        Assert.Equal(1ul, await Publish(b, 1));
        Assert.True(b.IsOwner(Topic));
        Assert.True(a.IsOwner(Topic)); // not noticed yet
        Assert.Equal(2ul, (await c.GetTopic(Topic).GetBoundsAsync().AsTask().WaitAsync(Timeout)).Next);
        Assert.False(a.IsOwner(Topic));
    }

    /// <summary>After a pass that may move the first offset, the next answers list storage again. Before, every
    /// concurrent answer listed it itself.</summary>
    [Fact]
    public async Task ConcurrentBoundsAfterAMergePassShareOneListing()
    {
        var storage = new FaultyEventLogStorage();
        await using var cluster = new EventLogCluster(storage);
        var a = cluster.Start("a", LeavingOptions);
        await Publish(a, 0);
        Assert.NotNull(await ((EventLogTopic)a.GetTopic(Topic)).MergeNowAsync());
        var lists = cluster.Nodes["a"].Storage.Lists;
        var listing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BetweenListingPages = async () =>
        {
            listing.TrySetResult();
            await gate.Task;
        };
        var handler = (IEventLogPeerHandler)a;
        var first = handler.GetBoundsAsync(Topic, default).AsTask();
        await listing.Task.WaitAsync(Timeout);
        var later = Enumerable.Range(0, 50).Select(_ => handler.GetBoundsAsync(Topic, default).AsTask()).ToArray();
        await Task.Delay(100); // they validate and wait for the listing
        gate.SetResult();
        Assert.Equal(new EventLogBounds(0, 1), (await first.WaitAsync(Timeout)).Bounds);
        Assert.All(await Task.WhenAll(later).WaitAsync(Timeout), r => Assert.Equal(new EventLogBounds(0, 1), r.Bounds));
        Assert.Equal(1, cluster.Nodes["a"].Storage.Lists - lists);
    }

    [Fact]
    public async Task RestartedNodeTakesOverItsPreviousSession()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        await Publish(a, 0);
        await cluster.Stop("a");
        var restarted = cluster.Start("a");
        Assert.Equal(1ul, await Publish(restarted, 1));
        Assert.True(restarted.IsOwner(Topic));
    }

    public enum IdleOwner { Live, RestartedAndFollowing, RestartedOnlyServing, Vanished }

    /// <summary>An idle topic costs one validation per heartbeat on its owner and nothing on followers, also after its
    /// owner restarted at the same endpoint or vanished: a follower or the restarted node takes the topic over instead
    /// of every follower polling storage.</summary>
    [Theory]
    [InlineData(IdleOwner.Live)]
    [InlineData(IdleOwner.RestartedAndFollowing)]
    [InlineData(IdleOwner.RestartedOnlyServing)]
    [InlineData(IdleOwner.Vanished)]
    public async Task IdleTopicCostsOneStorageRequestPerHeartbeat(IdleOwner scenario)
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        await Publish(a, 0);
        using var cancel = new CancellationTokenSource(Timeout);
        Task Follow(EventLogService node) => Task.Run(async () =>
        {
            try { await foreach (var _ in node.GetTopic(Topic).ReadAsync(0, null, cancel.Token)) { } }
            catch (OperationCanceledException) { }
        });
        var following = new List<Task> { Follow(b) };
        await Task.Delay(200);
        if (scenario != IdleOwner.Live) await cluster.Stop("a");
        if (scenario is IdleOwner.RestartedAndFollowing or IdleOwner.RestartedOnlyServing) a = cluster.Start("a");
        if (scenario == IdleOwner.RestartedAndFollowing) following.Add(Follow(a));
        await Task.Delay(1000); // ownership settles
        var before = cluster.Nodes.Values.Sum(n => n.Storage.Requests);
        var window = TimeSpan.FromSeconds(1);
        await Task.Delay(window);
        var requests = cluster.Nodes.Values.Sum(n => n.Storage.Requests) - before;
        var heartbeats = window / EventLogCluster.FastOptions.HeartbeatInterval;
        Assert.True(requests <= heartbeats * 1.5 + 5, $"{requests} storage requests in {heartbeats} heartbeats");
        Assert.Single(cluster.Nodes.Values, n => n.Service.IsOwner(Topic));
        Assert.Equal(1ul, await Publish(b, 1));
        await cancel.CancelAsync();
        await Task.WhenAll(following);
    }

    [Fact]
    public async Task OwnerTimeoutMustExceedHeartbeatInterval()
    {
        await using var cluster = new EventLogCluster();
        var node = cluster.Start("a", EventLogCluster.FastOptions with { OwnerTimeout = TimeSpan.FromMilliseconds(40) });
        Assert.Throws<ArgumentOutOfRangeException>(() => node.GetTopic(Topic));
    }

    public static TheoryData<string> InvalidOptions => new()
    {
        nameof(EventLogOptions.TakeoverAttempts), nameof(EventLogOptions.AmbiguousRetryDelay),
        nameof(EventLogOptions.ContentionBackoff), nameof(EventLogOptions.MergeInterval),
        nameof(EventLogOptions.DeletionDelay)
    };

    /// Before the fix these were taken as given: zero takeover attempts never let a node own a topic, zero delays
    /// retried or merged in a tight loop, and a negative deletion delay failed every merge pass before cleanup.
    [Theory]
    [MemberData(nameof(InvalidOptions))]
    public async Task OptionsTheLogCannotRunWithAreRejected(string option)
    {
        await using var cluster = new EventLogCluster();
        var options = EventLogCluster.FastOptions;
        options = option switch
        {
            nameof(EventLogOptions.TakeoverAttempts) => options with { TakeoverAttempts = 0 },
            nameof(EventLogOptions.AmbiguousRetryDelay) => options with { AmbiguousRetryDelay = TimeSpan.Zero },
            nameof(EventLogOptions.ContentionBackoff) => options with { ContentionBackoff = TimeSpan.Zero },
            nameof(EventLogOptions.MergeInterval) => options with { MergeInterval = TimeSpan.Zero },
            _ => options with { DeletionDelay = TimeSpan.FromSeconds(-1) }
        };
        var node = cluster.Start("a", options);
        Assert.Throws<ArgumentOutOfRangeException>(() => node.GetTopic(Topic));
    }

    [Fact]
    public async Task RemotePublicationReachesAnIdleRestartedOwner()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        await Publish(a, 0);
        await cluster.Stop("a");
        cluster.Start("a");
        Assert.Equal(1ul, await Publish(b, 1));
        Assert.True(cluster["a"].IsOwner(Topic));
    }

    [Fact]
    public async Task ReadStartingBeyondTheDurableEndFails()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a");
        await Publish(a, 0);
        await Assert.ThrowsAsync<EventLogOffsetNotAvailableException>(async () =>
        {
            await foreach (var _ in a.GetTopic(Topic).ReadAsync(5)) { }
        });
    }

    [Fact]
    public async Task ReplayFromStorageThenLiveIsGapFree()
    {
        await using var cluster = new EventLogCluster();
        var a = cluster.Start("a", EventLogCluster.FastOptions with { RecentCacheBytes = 200 });
        var b = cluster.Start("b");
        for (var i = 0; i < 100; i++) await Publish(a, i);
        using var cancel = new CancellationTokenSource(Timeout);
        var received = new List<ulong>();
        var reading = Task.Run(async () =>
        {
            await foreach (var record in b.GetTopic(Topic).ReadAsync(0, 150, cancel.Token)) received.Add(record.Offset);
        });
        for (var i = 100; i < 150; i++) await Publish(a, i);
        await reading.WaitAsync(Timeout);
        Assert.Equal(Enumerable.Range(0, 150).Select(i => (ulong)i), received);
    }
    [Fact]
    public async Task OwnerCandidateCreatedDuringDisposalIsStopped()
    {
        var storage = new FaultyEventLogStorage();
        var service = new EventLogService(storage, new InProcessEventLogTransport().From("a"), "a",
            new SystemReplicationScheduler(), EventLogCluster.FastOptions);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        storage.BeforeMutation = _ =>
        {
            blocked.TrySetResult();
            return new(gate.Task);
        };
        // A peer's submit carries its own cancellation, not the service's disposal.
        var submit = ((IEventLogPeerHandler)service).SubmitAsync(
            new(Topic, 1, 1, 1, false, 0, [Bytes(0)]), CancellationToken.None).AsTask();
        await blocked.Task.WaitAsync(Timeout);
        await service.DisposeAsync();
        storage.BeforeMutation = null;
        gate.SetResult();
        try
        {
            await submit.WaitAsync(Timeout);
        }
        catch (Exception error) when (error is not TimeoutException)
        {
        }
        await Task.Delay(200);
        // Before the fix the candidate attached to the disposed topic, which nothing stopped any more, so the disposed
        // service kept owning the topic and its heartbeats kept writing.
        Assert.False(service.IsOwner(Topic));
        var mutations = storage.Operations.Count;
        await Task.Delay(EventLogCluster.FastOptions.HeartbeatInterval * 5);
        Assert.Equal(mutations, storage.Operations.Count);
    }
}
