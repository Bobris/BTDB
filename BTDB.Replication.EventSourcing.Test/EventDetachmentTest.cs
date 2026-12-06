using BTDB.EventStoreLayer;
using BTDB.KVDBLayer;
using Xunit;

namespace BTDB.Replication.EventSourcing.Test;

/// <summary>A node of an older build reads events a newer build published after its database detached.</summary>
public class EventDetachmentTest
{
    static readonly TimeSpan Wait = TimeSpan.FromSeconds(10);

    // The older build lacks AddPure: its record names a type this process cannot load.
    sealed class OlderBuildMapper : ITypeNameMapper
    {
        readonly FullNameTypeMapper _inner = new();
        public string ToName(Type type) => _inner.ToName(type);
        public Type? ToType(string name) => name.Contains(nameof(AddPure)) ? null : _inner.ToType(name);
    }

    static EventPublisher OlderBuild(TestDatabase db, Topics fixture, Task detached, TimeSpan drain) =>
        new(db.Objects, fixture.Data, fixture.Metadata, new Handler().Dispatcher(),
            new()
            {
                TimeProvider = new FixedTime(), TypeNameMapper = new OlderBuildMapper(),
                Detachment = new EventDetachmentOptions(cancellation => detached.WaitAsync(cancellation))
                    { DrainTimeout = drain }
            }, db.Capture);

    sealed record Topics(MemoryTopic Data, InMemoryVersionedBlob Metadata);

    // DisposeAsync rethrows the fault the test already observed through Completion.
    static async Task DisposeFaulted(EventPublisher publisher)
    {
        try { await publisher.DisposeAsync(); }
        catch (Exception) when (publisher.Completion.IsFaulted) { }
    }

    [Fact]
    public async Task DetachedNodeStopsConsumingAtAnUnreadableEventAndDrainsBeforeCompletionFaults()
    {
        using var newer = await TestDatabase.OpenAsync();
        using var canonical = newer.CopyCanonicalBase();
        using var older = await TestDatabase.OpenAsync(canonical);
        var fixture = new Topics(new MemoryTopic("data"), new InMemoryVersionedBlob());
        var detached = new TaskCompletionSource();
        await using var leader = newer.Publisher(fixture.Data, fixture.Metadata, new Handler());
        var old = OlderBuild(older, fixture, detached.Task, TimeSpan.FromSeconds(1));
        await Task.WhenAll(leader.StartAsync(), old.StartAsync());
        await leader.PublishAndWaitAsync(new Add { Amount = 1 });
        await old.WaitForAppliedAsync(1).WaitAsync(Wait);

        await leader.PublishAsync(new AddPure { Amount = 2 }); // a type only the newer build knows
        detached.SetResult(); // the detachment may be reported after the unreadable event arrived
        var applied = Assert.ThrowsAsync<TimeoutException>(() => old.WaitForAppliedAsync(2));
        Assert.IsType<EventConsumptionStoppedException>((await applied.WaitAsync(Wait)).InnerException);

        // Publishing still reaches the leader, but no local consume will ever answer the wait.
        var published = await Assert.ThrowsAsync<TimeoutException>(() => old.PublishAndWaitAsync(new Add { Amount = 3 }))
            .WaitAsync(Wait);
        Assert.Equal(2ul, Assert.IsType<EventConsumptionStoppedException>(published.InnerException).EventId);
        await leader.WaitForAppliedAsync(3).WaitAsync(Wait);
        Assert.Equal(3, newer.Read().Length);

        // Running requests may still read the local database until the drain timeout.
        Assert.False(old.Completion.IsCompleted);
        Assert.Equal(1ul, old.LastAppliedEventId);
        Assert.Single(older.Read());
        var stopped = await Assert.ThrowsAsync<EventConsumptionStoppedException>(() => old.Completion).WaitAsync(Wait);
        Assert.Equal(2ul, stopped.EventId);
        Assert.IsType<BTDBException>(stopped.InnerException);
        await DisposeFaulted(old);
    }

    [Fact]
    public async Task UnreadableEventWithoutDetachmentStopsThePublisherWithItsError()
    {
        using var newer = await TestDatabase.OpenAsync();
        using var canonical = newer.CopyCanonicalBase();
        using var older = await TestDatabase.OpenAsync(canonical);
        var fixture = new Topics(new MemoryTopic("data"), new InMemoryVersionedBlob());
        await using var leader = newer.Publisher(fixture.Data, fixture.Metadata, new Handler());
        var old = OlderBuild(older, fixture, new TaskCompletionSource().Task, TimeSpan.FromMilliseconds(200));
        await Task.WhenAll(leader.StartAsync(), old.StartAsync());
        await leader.PublishAsync(new AddPure { Amount = 1 });
        await Assert.ThrowsAsync<BTDBException>(() => old.Completion).WaitAsync(Wait);
        Assert.Equal(0ul, old.LastAppliedEventId);
        await DisposeFaulted(old);
    }

    // A handler meets data it cannot load, such as a newer build's type in a field declared as object.
    static EventPublisher UnknownDataAt(int amount, TestDatabase db, Topics fixture, EventDetachmentOptions? detachment) =>
        new(db.Objects, fixture.Data, fixture.Metadata,
            new Handler
            {
                Consuming = ev =>
                {
                    if (ev is AddPure added && added.Amount == amount)
                        throw new UnreadableEventDataException("The result holds a type this build cannot load.");
                }
            }.Dispatcher(),
            new() { TimeProvider = new FixedTime(), Detachment = detachment }, db.Capture);

    [Fact]
    public async Task UnknownDataStopsConsumptionOfADetachedNodeLikeAnUnreadableEvent()
    {
        using var newer = await TestDatabase.OpenAsync();
        using var canonical = newer.CopyCanonicalBase();
        using var older = await TestDatabase.OpenAsync(canonical);
        var fixture = new Topics(new MemoryTopic("data"), new InMemoryVersionedBlob());
        var detached = new TaskCompletionSource();
        await using var leader = newer.Publisher(fixture.Data, fixture.Metadata, new Handler());
        var old = UnknownDataAt(2, older, fixture,
            new EventDetachmentOptions(cancellation => detached.Task.WaitAsync(cancellation)) { DrainTimeout = TimeSpan.FromSeconds(1) });
        await Task.WhenAll(leader.StartAsync(), old.StartAsync());
        await leader.PublishAsync(new AddPure { Amount = 1 });
        await leader.PublishAsync(new AddPure { Amount = 2 });
        detached.SetResult();
        var applied = await Assert.ThrowsAsync<TimeoutException>(() => old.WaitForAppliedAsync(2)).WaitAsync(Wait);
        var stopped = Assert.IsType<EventConsumptionStoppedException>(applied.InnerException);
        Assert.Equal(2ul, stopped.EventId);
        Assert.IsType<UnreadableEventDataException>(stopped.InnerException);
        // The event before it is applied; the event's own writes are rolled back.
        Assert.Equal(1ul, old.LastAppliedEventId);
        Assert.Single(older.Read());
        Assert.Same(stopped, await Assert.ThrowsAsync<EventConsumptionStoppedException>(() => old.Completion).WaitAsync(Wait));
        await DisposeFaulted(old);
    }

    [Fact]
    public async Task UnknownDataWithoutDetachmentStopsThePublisherInsteadOfRejectingTheEvent()
    {
        using var newer = await TestDatabase.OpenAsync();
        using var canonical = newer.CopyCanonicalBase();
        using var older = await TestDatabase.OpenAsync(canonical);
        var fixture = new Topics(new MemoryTopic("data"), new InMemoryVersionedBlob());
        await using var leader = newer.Publisher(fixture.Data, fixture.Metadata, new Handler());
        var old = UnknownDataAt(1, older, fixture, null);
        await Task.WhenAll(leader.StartAsync(), old.StartAsync());
        await leader.PublishAsync(new AddPure { Amount = 1 });
        await Assert.ThrowsAsync<UnreadableEventDataException>(() => old.Completion).WaitAsync(Wait);
        Assert.Equal(0ul, old.LastAppliedEventId);
        Assert.Empty(older.Read());
        await DisposeFaulted(old);
    }

    [Fact]
    public async Task DisposingWhileDrainingEndsWithoutAFault()
    {
        using var newer = await TestDatabase.OpenAsync();
        using var canonical = newer.CopyCanonicalBase();
        using var older = await TestDatabase.OpenAsync(canonical);
        var fixture = new Topics(new MemoryTopic("data"), new InMemoryVersionedBlob());
        await using var leader = newer.Publisher(fixture.Data, fixture.Metadata, new Handler());
        var old = OlderBuild(older, fixture, Task.CompletedTask, TimeSpan.FromMinutes(5));
        await Task.WhenAll(leader.StartAsync(), old.StartAsync());
        await leader.PublishAsync(new AddPure { Amount = 1 });
        await Assert.ThrowsAsync<TimeoutException>(() => old.WaitForAppliedAsync(1)).WaitAsync(Wait);
        await old.DisposeAsync().AsTask().WaitAsync(Wait);
        Assert.True(old.Completion.IsCompletedSuccessfully);
    }

    [Fact]
    public void DrainTimeoutMustBePositive()
    {
        var options = new EventPublisherOptions
            { Detachment = new EventDetachmentOptions(_ => Task.CompletedTask) { DrainTimeout = TimeSpan.Zero } };
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new EventPublisher(new BTDB.ODBLayer.ObjectDB(), new MemoryTopic("data"), new InMemoryVersionedBlob(),
                new EventDispatcher(), options));
    }
}
