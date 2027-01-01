using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using BTDB.Replication.EventLog;
using BTDB.Replication.EventSourcing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace BTDB.Replication.Node.Test;

/// <summary>Holds this node's consumption of notes while closed, as a slow node would.</summary>
[ManualEventHandler]
public sealed class GatedNoteHandler : IEventHandler<NoteAdded, NoteResult>
{
    readonly NoteAddedHandler _inner = new();
    public readonly ManualResetEventSlim Open = new(true);
    TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Completes once a consume waits at the closed gate.</summary>
    public Task Reached => Volatile.Read(ref _reached).Task;

    public void Close()
    {
        Volatile.Write(ref _reached, new(TaskCreationOptions.RunContinuationsAsynchronously));
        Open.Reset();
    }

    public NoteResult? Validate(NoteAdded ev) => _inner.Validate(ev);

    public NoteResult Consume(NoteAdded ev)
    {
        if (!Open.IsSet)
        {
            Volatile.Read(ref _reached).TrySetResult();
            Open.Wait();
        }
        return _inner.Consume(ev);
    }
}

/// <summary>Collects what a node logs.</summary>
sealed class CollectedLogs : ILoggerProvider
{
    public readonly ConcurrentQueue<(LogLevel Level, string Message)> Entries = new();
    public ILogger CreateLogger(string categoryName) => new Logger(this);
    public void Dispose() { }

    sealed class Logger(CollectedLogs logs) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => logs.Entries.Enqueue((logLevel, formatter(state, exception)));
    }
}

/// <summary>Catching up before a read: nodes of one cluster over a shared directory, each on its own loopback port.</summary>
public class CatchUpTest
{
    static NodeClusterOptions Cluster(string nodeId) => new()
    {
        NodeId = nodeId, PeerUrl = TestNode.FreeLoopbackUrl(), PeerKey = "test-peer-key", SharedDirectory = "../shared"
    };

    static BTDBNodeOptions Gated(string nodeId, GatedNoteHandler gate) => TestDomain.Options(cluster: Cluster(nodeId)) with
    {
        Handlers = _ => new EventDispatcher().Register<NoteAdded, NoteResult>(gate)
    };

    static async Task<TestNode> StartAsync(TempDirectory root, string nodeId, BTDBNodeOptions? options = null,
        Action<WebApplicationBuilder>? configureBuilder = null, Action<WebApplication>? configureApp = null)
    {
        var node = await TestNode.StartAsync(Path.Combine(root.Path, nodeId),
            options ?? TestDomain.Options(cluster: Cluster(nodeId)), configureBuilder, configureApp);
        await node.ReadyAsync();
        return node;
    }

    static bool IsOwner(TestNode node) => node.Services.GetRequiredService<EventLogService>().IsOwner(BTDBNode.DataTopic);

    [Fact]
    public async Task CatchUpSeesAnEventPublishedOnAnotherNode()
    {
        using var root = new TempDirectory();
        var gate = new GatedNoteHandler();
        await using var first = await StartAsync(root, "node-1");
        await using var second = await StartAsync(root, "node-2");
        await using var third = await StartAsync(root, "node-3", Gated("node-3", gate));
        try
        {
            gate.Close();
            var id = await first.AddNoteAsync("published on the first node");
            var held = third.Node.CatchUpAsync().AsTask();
            await gate.Reached.WaitAsync(TestNode.Timeout); // the third node received the event and holds it
            Assert.False(held.IsCompleted);

            // The second node reads it at once after its catch-up, without waiting for it to arrive.
            using (await second.Node.StartQueryAsync())
            {
                await Ambient.CatchUpAsync().AsTask().WaitAsync(TestNode.Timeout);
                Assert.Equal("published on the first node", Ambient.Relation<INoteTable>().FindByIdOrDefault(id)?.Text);
            }

            gate.Open.Set();
            var eventId = await held.WaitAsync(TestNode.Timeout);
            Assert.True(third.Node.LastAppliedEventId >= eventId);
            Assert.Equal("published on the first node", await third.FindNoteAsync(id));
        }
        finally
        {
            gate.Open.Set();
        }
    }

    [Fact]
    public async Task ConcurrentCatchUpsShareOneRequestToTheTopicOwner()
    {
        using var root = new TempDirectory();
        var requests = new ConcurrentDictionary<string, int>();
        TaskCompletionSource? hold = null;
        void CountBounds(WebApplication app, string nodeId) => app.Use(async (http, next) =>
        {
            if (http.Request.Path.StartsWithSegments("/_btdb/eventlog/v1/bounds"))
            {
                if (requests.AddOrUpdate(nodeId, 1, (_, count) => count + 1) == 1 && Volatile.Read(ref hold) is { } held)
                    await held.Task;
            }
            await next(http);
        });
        EventPublisherOptions? clusterOptions = null;
        await using var first = await StartAsync(root, "node-1", TestDomain.Options(cluster: Cluster("node-1")) with
        {
            ConfigureEventPublisher = options => clusterOptions = options
        }, configureApp: app => CountBounds(app, "node-1"));
        await using var second = await StartAsync(root, "node-2", configureApp: app => CountBounds(app, "node-2"));
        Assert.False(clusterOptions!.SoleWriter);
        await first.AddNoteAsync("makes the topic's owner");
        var (owner, follower) = IsOwner(first) ? (first, second) : (second, first);
        Assert.True(IsOwner(owner));
        var expected = owner.Node.LastAppliedEventId;

        // The owner answers 1,000 catch-ups on the follower with two requests: the one held, and the next one that
        // serves every call made meanwhile.
        requests.Clear();
        Volatile.Write(ref hold, new(TaskCreationOptions.RunContinuationsAsynchronously));
        var calls = Enumerable.Range(0, 1000).Select(_ => follower.Node.CatchUpAsync().AsTask()).ToArray();
        await TestNode.EventuallyAsync(() => Task.FromResult(requests.IsEmpty ? null : requests), "the first request");
        hold!.SetResult();
        Assert.All(await Task.WhenAll(calls).WaitAsync(TestNode.Timeout), eventId => Assert.Equal(expected, eventId));
        Assert.Equal(2, Assert.Single(requests).Value);

        // On the owner, catch-ups send no request at all.
        requests.Clear();
        Assert.All(await Task.WhenAll(Enumerable.Range(0, 1000).Select(_ => owner.Node.CatchUpAsync().AsTask()))
            .WaitAsync(TestNode.Timeout), eventId => Assert.Equal(expected, eventId));
        Assert.True(requests.IsEmpty);
    }

    [Fact]
    public void TheCatchUpLimitIsPositive()
    {
        Assert.Equal(20, new BTDBQueryAttribute { CatchUp = true }.CatchUpTimeoutSeconds);
        Assert.Throws<ArgumentOutOfRangeException>(() => new BTDBQueryAttribute { CatchUpTimeoutSeconds = 0 });
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new EndpointStub().WithBTDBCatchUp(TimeSpan.Zero));
    }

    sealed class EndpointStub : IEndpointConventionBuilder
    {
        public void Add(Action<EndpointBuilder> convention) { }
    }

    [Fact]
    public async Task CatchUpOnASingleNodeReadsNothing()
    {
        using var root = new TempDirectory();
        EventPublisherOptions? captured = null;
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options() with
        {
            ConfigureEventPublisher = options => captured = options
        });
        await node.ReadyAsync();
        Assert.True(captured!.SoleWriter); // the publisher asks its event log nothing (EventSourcing tests)
        var id = await node.AddNoteAsync("single");
        Assert.Equal(node.Node.LastAppliedEventId, await node.Node.CatchUpAsync().AsTask().WaitAsync(TestNode.Timeout));
        using (await node.Node.StartQueryAsync())
        {
            await Ambient.CatchUpAsync().AsTask().WaitAsync(TestNode.Timeout);
            Assert.Equal("single", Ambient.Relation<INoteTable>().FindByIdOrDefault(id)?.Text);
        }
    }

    /// <summary>The request passed the readiness gate, but the node then met an event its build cannot read: it answers
    /// 503 instead of running the handler on data that only falls behind.</summary>
    [Fact]
    public async Task ACatchUpThatEndsAtAnUnreadableEventAnswers503()
    {
        using var root = new TempDirectory();
        var gate = new GatedNoteHandler();
        var served = 0;
        await using var newer = await StartAsync(root, "node-1");
        await using var older = await StartAsync(root, "node-2",
            Gated("node-2", gate) with { TypeNameMapper = new OlderBuildMapper() }, configureApp: app =>
                app.MapGet("/count", () =>
                {
                    Interlocked.Increment(ref served);
                    return Ambient.Relation<INoteTable>().Count;
                }).WithBTDBCatchUp());
        try
        {
            gate.Close();
            var id = await newer.AddNoteAsync("held on the older node");
            await gate.Reached.WaitAsync(TestNode.Timeout);
            await newer.Node.PublishAsync(new NoteRemoved { Id = id });
            using var client = new HttpClient { BaseAddress = older.Address };
            var request = client.GetAsync("/count"); // waits for both events
            await Task.Delay(300);
            Assert.False(request.IsCompleted);
            Assert.True(older.Node.IsReady);
            gate.Open.Set();
            Assert.Equal(System.Net.HttpStatusCode.ServiceUnavailable, (await request.WaitAsync(TestNode.Timeout)).StatusCode);
            Assert.Equal(0, served);
        }
        finally
        {
            gate.Open.Set();
        }
    }

    [Fact]
    public async Task CatchUpsGoOnWhileTheTopicOwnerStops()
    {
        using var root = new TempDirectory();
        await using var first = await StartAsync(root, "node-1");
        await using var second = await StartAsync(root, "node-2");
        await first.AddNoteAsync("makes the topic's owner");
        var (owner, other) = IsOwner(first) ? (first, second) : (second, first);
        var before = await other.AddNoteAsync("published before the stop");
        // Spread over the stop, so some ask the stopping owner and others its successor or storage.
        var catchUps = Task.WhenAll(Enumerable.Range(0, 50).Select(async i =>
        {
            await Task.Delay(i * 20);
            await other.Node.CatchUpAsync().AsTask().WaitAsync(TestNode.Timeout);
            return await other.FindNoteAsync(before);
        }));
        await owner.Host.StopAsync();
        Assert.All(await catchUps.WaitAsync(TestNode.Timeout), text => Assert.Equal("published before the stop", text));
        var after = await other.AddNoteAsync("published after the stop");
        await other.Node.CatchUpAsync().AsTask().WaitAsync(TestNode.Timeout);
        Assert.Equal("published after the stop", await other.FindNoteAsync(after));
    }

    [Fact]
    public async Task TheCatchUpHelperWaitsForAWriteMadeOnAnotherNode()
    {
        using var root = new TempDirectory();
        var gate = new GatedNoteHandler();
        var logs = new CollectedLogs();
        var served = 0;
        string Read(ulong id) => Ambient.Relation<INoteTable>().FindByIdOrDefault(id)?.Text ?? "missing";
        void Map(WebApplication app)
        {
            app.MapGet("/notes/{id}", (ulong id) => Read(id)).WithBTDBCatchUp();
            app.MapGet("/attributed/{id}", [BTDBQuery(CatchUp = true)] (ulong id) => Read(id));
            app.MapGet("/limited/{id}", (ulong id) => Read(id)).WithBTDBCatchUp(TimeSpan.FromMilliseconds(300));
            app.MapGet("/aborted/{id}", (ulong id) =>
            {
                Interlocked.Increment(ref served);
                return Read(id);
            }).WithBTDBCatchUp();
        }
        var failures = new ConcurrentQueue<string?>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Name == "btdb.node.catch_up.failures" &&
                instrument.Meter.Tags?.Any(tag => tag is { Key: "btdb.node.id", Value: "node-2" }) == true)
                meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            foreach (var tag in tags)
                if (tag.Key == "reason") failures.Enqueue(tag.Value as string);
        });
        listener.Start();

        await using var writer = await StartAsync(root, "node-1");
        await using var reader = await StartAsync(root, "node-2", Gated("node-2", gate),
            builder => builder.Logging.AddProvider(logs), Map);
        using var client = new HttpClient { BaseAddress = reader.Address, Timeout = TestNode.Timeout };
        try
        {
            // The handler runs only once the reader applied the note, which it holds at the gate.
            gate.Close();
            var id = await writer.AddNoteAsync("pushed");
            var read = client.GetStringAsync($"/notes/{id}");
            var attributed = client.GetStringAsync($"/attributed/{id}");
            await gate.Reached.WaitAsync(TestNode.Timeout);
            // A short limit runs the handler on what the reader has, and warns.
            Assert.Equal("missing", await client.GetStringAsync($"/limited/{id}"));
            Assert.False(read.IsCompleted);
            Assert.False(attributed.IsCompleted);
            Assert.Contains(logs.Entries, entry => entry.Level == LogLevel.Warning &&
                                                  entry.Message.Contains($"/limited/{id}") &&
                                                  entry.Message.Contains("did not finish within"));
            Assert.Equal("timeout", Assert.Single(failures));

            // An aborted request ends without running its handler.
            using (var abort = new CancellationTokenSource())
            {
                var aborted = client.GetStringAsync($"/aborted/{id}", abort.Token);
                await Task.Delay(200);
                abort.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => aborted);
                await Task.Delay(500); // the server sees the closed connection
            }

            gate.Open.Set();
            Assert.Equal("pushed", await read.WaitAsync(TestNode.Timeout));
            Assert.Equal("pushed", await attributed.WaitAsync(TestNode.Timeout));
            Assert.Equal("pushed", await client.GetStringAsync($"/aborted/{id}"));
            Assert.Equal(1, Volatile.Read(ref served));
            Assert.Single(failures); // cancellation by the aborted request is no failure
        }
        finally
        {
            gate.Open.Set();
        }
    }
}
