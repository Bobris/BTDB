using BTDB.EventStoreLayer;
using BTDB.Replication;
using BTDB.Replication.EventSourcing;
using BTDB.Replication.Test;
using Xunit;

namespace BTDB.BackendActions.Test;

/// <summary>A node of an older build consumes actions of a newer one: an input, result or progress of a type it cannot
/// load makes the event unreadable, as an event of an unknown type is.</summary>
public class ActionDetachmentTest
{
    sealed class OlderBuild(string hidden) : ITypeNameMapper
    {
        readonly FullNameTypeMapper _inner = new();
        public string ToName(Type type) => _inner.ToName(type);
        public Type? ToType(string name) => name.Contains(hidden) ? null : _inner.ToType(name);
    }

    [Theory]
    [InlineData(nameof(ProcessOrder), false, 0ul)] // the input of ActionEnqueued, event 1
    [InlineData(nameof(OrderResult), false, 3ul)] // the result of ActionFinished, event 4
    [InlineData(nameof(OrderResult), true, 3ul)] // the progress of ActionInterrupted, event 4
    public async Task AnOlderBuildStopsAtAnActionTypeItCannotLoad(string hidden, bool interrupt, ulong applied)
    {
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var time = new TestTime();
        await using var newer = await Node.StartAsync(data, metadata, time);
        var older = await Node.StartAsync(data, metadata, time, typeNames: new OlderBuild(hidden));
        var id = await newer.Query(a => a.EnqueueAsync(new ProcessOrder { TenantId = 7, Amount = 5 }));
        var session = Guid.NewGuid();
        await newer.Publisher.PublishAsync(new CoordinatorActivated { Session = session });
        await newer.Publisher.PublishAsync(new ActionsStarted
        {
            Session = session,
            Actions = [new() { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, WorkerSession = session }]
        });
        if (interrupt)
            await newer.Publisher.PublishAsync(new ActionInterrupted
                { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, Progress = new OrderResult { Text = "half" } });
        else
            await newer.Publisher.PublishAsync(new ActionFinished
            {
                TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, Kind = ActionOutcomeKind.Completed,
                Result = new OrderResult { Text = "done" }
            });
        await newer.Publisher.WaitForAppliedAsync(4);
        Assert.Empty(newer.Recorder.FinishFailures);

        var error = await Assert.ThrowsAsync<UnreadableEventDataException>(() => older.Publisher.Completion)
            .WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Contains(hidden, error.Message);
        Assert.Equal(applied, older.Publisher.LastAppliedEventId);
        Assert.Empty(older.Recorder.FinishFailures); // OnFinished is not called with a stand-in for the result
        try { await older.DisposeAsync(); }
        catch (UnreadableEventDataException) { }
    }
}
