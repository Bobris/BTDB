using Xunit;

namespace BTDB.Replication.EventSourcing.Test;

/// <summary>Two publishers on one topic, as on two nodes; the second one's input can be held.</summary>
public class CatchUpTest
{
    static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    sealed class Nodes : IAsyncDisposable
    {
        TestDatabase _firstDatabase = null!;
        internal TestDatabase SecondDatabase = null!;
        internal readonly MemoryTopic Data = new("data");
        internal DelayedTopic SecondInput = null!;
        internal EventPublisher First = null!;
        internal EventPublisher Second = null!;

        internal static async Task<Nodes> StartAsync(Handler? secondHandler = null,
            Func<EventPublisherOptions, EventPublisherOptions>? secondOptions = null)
        {
            var nodes = new Nodes();
            nodes._firstDatabase = await TestDatabase.OpenAsync();
            nodes.SecondDatabase = await TestDatabase.OpenAsync(nodes._firstDatabase.CopyCanonicalBase());
            var metadata = new InMemoryVersionedBlob();
            nodes.SecondInput = new(nodes.Data);
            nodes.First = nodes._firstDatabase.Publisher(nodes.Data, metadata, new Handler());
            var options = new EventPublisherOptions { TimeProvider = new FixedTime() };
            nodes.Second = new(nodes.SecondDatabase.Objects, nodes.SecondInput, metadata,
                (secondHandler ?? new Handler()).Dispatcher(), secondOptions?.Invoke(options) ?? options,
                nodes.SecondDatabase.Capture);
            await Task.WhenAll(nodes.First.StartAsync(), nodes.Second.StartAsync()).WaitAsync(Wait);
            return nodes;
        }

        public async ValueTask DisposeAsync()
        {
            await First.DisposeAsync();
            await Second.DisposeAsync();
            _firstDatabase.Dispose();
            SecondDatabase.Dispose();
        }
    }

    [Fact]
    public async Task CatchUpWaitsForAnEventPublishedElsewhere()
    {
        await using var nodes = await Nodes.StartAsync();
        Assert.Equal(0ul, await nodes.Second.CatchUpAsync().AsTask().WaitAsync(Wait)); // nothing accepted yet

        await nodes.First.PublishAndWaitAsync(new Add { Amount = 1 });
        var catchUp = nodes.Second.CatchUpAsync().AsTask();
        await nodes.SecondInput.Waiting.Task.WaitAsync(Wait); // the second node holds the record unapplied
        Assert.False(catchUp.IsCompleted);
        Assert.Empty(nodes.SecondDatabase.Read());

        nodes.SecondInput.Release.SetResult();
        Assert.Equal(1ul, await catchUp.WaitAsync(Wait));
        Assert.Single(nodes.SecondDatabase.Read());
        Assert.Equal(1ul, await nodes.First.CatchUpAsync().AsTask().WaitAsync(Wait)); // the publishing node too
    }

    // Another node's publication, outside the caller's query scope, which refuses a second publisher.
    static Task PublishElsewhere(EventPublisher publisher, int amount)
    {
        using (ExecutionContext.SuppressFlow())
            return Task.Run(() => publisher.PublishAndWaitAsync(new Add { Amount = amount }));
    }

    [Fact]
    public async Task CatchUpRefreshesTheQueryScope()
    {
        await using var nodes = await Nodes.StartAsync();
        nodes.SecondInput.Release.SetResult();
        using (nodes.Second.StartQuery())
        {
            Assert.Empty(Ambient.Relation<IEntries>()); // opens the scope's snapshot
            await PublishElsewhere(nodes.First, 1).WaitAsync(Wait);
            await nodes.Second.WaitForAppliedAsync(1).WaitAsync(Wait);
            Assert.Empty(Ambient.Relation<IEntries>()); // the scope keeps its snapshot
            Assert.Equal(1ul, await nodes.Second.CatchUpAsync().AsTask().WaitAsync(Wait));
            Assert.Single(Ambient.Relation<IEntries>());

            // Through the scope, without naming the publisher.
            await PublishElsewhere(nodes.First, 2).WaitAsync(Wait);
            Assert.Equal(2ul, await Ambient.CatchUpAsync().AsTask().WaitAsync(Wait));
            Assert.Equal(2, Ambient.Relation<IEntries>().Count());
        }
    }

    [Fact]
    public async Task AmbientCatchUpNeedsAQueryScope()
    {
        InvalidOperationException? duringConsumption = null;
        var handler = new Handler
        {
            Consuming = ev =>
            {
                try { _ = Ambient.CatchUpAsync(); }
                catch (InvalidOperationException error) { duringConsumption = error; }
            }
        };
        await using var nodes = await Nodes.StartAsync(handler);
        nodes.SecondInput.Release.SetResult();
        Assert.Throws<InvalidOperationException>(() => { _ = Ambient.CatchUpAsync(); });

        await nodes.First.PublishAndWaitAsync(new Add { Amount = 1 });
        await nodes.Second.WaitForAppliedAsync(1).WaitAsync(Wait);
        Assert.NotNull(duringConsumption); // it would wait for the event being consumed
    }

    [Fact]
    public async Task ACatchUpWaitingForTheTopicsEndEndsOnCancellationOrDisposal()
    {
        await using var nodes = await Nodes.StartAsync();
        nodes.SecondInput.Release.SetResult();
        var answer = new TaskCompletionSource();
        nodes.Data.BeforeBounds = () => answer.Task;

        using var cancel = new CancellationTokenSource();
        var cancelled = nodes.Second.CatchUpAsync(cancel.Token).AsTask();
        var disposed = nodes.Second.CatchUpAsync().AsTask();
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled).WaitAsync(Wait);
        Assert.False(disposed.IsCompleted);

        await nodes.Second.DisposeAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => disposed).WaitAsync(Wait);
    }

    [Fact]
    public async Task ASoleWriterCatchesUpWithoutAskingTheTopic()
    {
        await using var nodes = await Nodes.StartAsync(secondOptions: options => options with { SoleWriter = true });
        nodes.SecondInput.Release.SetResult();
        await nodes.Second.PublishAndWaitAsync(new Add { Amount = 1 });
        var requests = nodes.Data.BoundsRequests;
        Assert.Equal(1ul, await nodes.Second.CatchUpAsync().AsTask().WaitAsync(Wait));
        using (nodes.Second.StartQuery())
            Assert.Equal(1ul, await Ambient.CatchUpAsync().AsTask().WaitAsync(Wait));
        Assert.Equal(requests, nodes.Data.BoundsRequests);
    }

    [Fact]
    public async Task EveryCatchUpIsReported()
    {
        var reports = new System.Collections.Concurrent.ConcurrentQueue<EventCatchUpReport>();
        await using var nodes = await Nodes.StartAsync(secondOptions: options => options with
        {
            OnCatchUp = report =>
            {
                reports.Enqueue(report);
                throw new InvalidOperationException("Ignored: only a report.");
            }
        });
        await nodes.First.PublishAndWaitAsync(new Add { Amount = 1 });
        var caughtUp = nodes.Second.CatchUpAsync().AsTask();
        await nodes.SecondInput.Waiting.Task.WaitAsync(Wait);
        nodes.SecondInput.Release.SetResult();
        Assert.Equal(1ul, await caughtUp.WaitAsync(Wait));
        var report = Assert.Single(reports);
        Assert.Equal((1ul, 1ul, null, false), (report.EventId, report.Lag, report.Error, report.Cancelled));

        var answer = new TaskCompletionSource();
        nodes.Data.BeforeBounds = () => answer.Task;
        using var cancel = new CancellationTokenSource();
        var cancelled = nodes.Second.CatchUpAsync(cancel.Token).AsTask();
        cancel.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled).WaitAsync(Wait);
        Assert.Equal(2, reports.Count);
        Assert.True(reports.Last() is { Cancelled: true, EventId: null, Error: OperationCanceledException });

        await nodes.Second.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => nodes.Second.CatchUpAsync().AsTask());
        Assert.True(reports.Last() is { Cancelled: false, EventId: null, Error: ObjectDisposedException });
    }

    [Fact]
    public async Task CatchUpAfterDisposalFails()
    {
        await using var nodes = await Nodes.StartAsync();
        await nodes.Second.DisposeAsync();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => nodes.Second.CatchUpAsync().AsTask());
    }
}
