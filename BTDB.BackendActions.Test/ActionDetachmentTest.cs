using BTDB.EventStoreLayer;
using BTDB.Replication;
using BTDB.Replication.EventSourcing;
using BTDB.Replication.Test;
using Xunit;

namespace BTDB.BackendActions.Test;

/// <summary>A node of an older build consumes actions of a newer one: an input, result or progress of a type it cannot
/// load makes the event unreadable, as an event of an unknown type is, unless the action takes no result.</summary>
public class ActionDetachmentTest
{
    // A build that cannot load the types whose names contain the hidden text.
    sealed class BuildWithout(string hidden) : ITypeNameMapper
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
        var older = await Node.StartAsync(data, metadata, time, typeNames: new BuildWithout(hidden));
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

    /// <summary>The action became one with no result (<see cref="ActionInput"/>), and the result class an earlier build's
    /// worker reported is gone from this build. The type drops what was reported unread, so the event applies, and a
    /// replica that can still load the class writes the same native history: a follower of the later build does not
    /// diverge from an earlier leader during a rolling upgrade, and a replay of the history does not stop at it.</summary>
    [Theory]
    [InlineData(false)] // the result of ActionFinished, event 4
    [InlineData(true)] // the progress of ActionInterrupted, event 4
    public async Task AnActionWithoutResultDropsAReportedResultThisBuildCannotLoad(bool interrupt)
    {
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var time = new TestTime();
        static void Register(BackendActions actions, Recorder recorder) => actions.Register(new QuietHandler(recorder));
        await using var earlier = await Node.StartAsync(data, metadata, time, register: Register);
        await using var later = await Node.StartAsync(data, metadata, time, files: earlier.CopyFiles(), register: Register,
            typeNames: new BuildWithout(nameof(OrderResult)));
        var id = await earlier.Query(a => a.EnqueueAsync(new QuietOrder { TenantId = 7, Amount = 5 }));
        var session = Guid.NewGuid();
        await earlier.Publisher.PublishAsync(new CoordinatorActivated { Session = session });
        await earlier.Publisher.PublishAsync(new ActionsStarted
        {
            Session = session,
            Actions = [new() { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, WorkerSession = session }]
        });
        if (interrupt)
            await earlier.Publisher.PublishAsync(new ActionInterrupted
                { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, Progress = new OrderResult { Text = "half" } });
        else
            await earlier.Publisher.PublishAsync(new ActionFinished
            {
                TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, Kind = ActionOutcomeKind.Completed,
                Result = new OrderResult { Text = "done" }
            });
        await earlier.Publisher.WaitForAppliedAsync(4);
        await later.Publisher.WaitForAppliedAsync(4).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.False(later.Publisher.Completion.IsCompleted);
        Assert.Equal(earlier.NativeTrl(), later.NativeTrl());
        foreach (var node in new[] { earlier, later })
        {
            Assert.Empty(node.Recorder.FinishFailures);
            if (interrupt)
            {
                Assert.Empty(node.Recorder.Outcomes); // no Progress outcome for a type that takes no result
                var row = Assert.Single(node.Queued);
                Assert.False(row.IsStarted);
                Assert.Equal(1ul, row.InterruptedAttempts);
            }
            else
            {
                Assert.Equal(new Outcome(nameof(QuietOrder), id, ActionOutcomeKind.Completed, 1, null, null, "5"),
                    Assert.Single(node.Recorder.Outcomes));
                Assert.Empty(node.Queued);
            }
        }
    }

    sealed class QuietHandler(Recorder recorder) : IActionHandler<QuietOrder>
    {
        public Task ExecuteAsync(QuietOrder input, IActionContext context) => Task.CompletedTask;

        public void OnFinished(QuietOrder input, ActionOutcome<EmptyActionResult> outcome) =>
            recorder.Outcomes.Enqueue(new(nameof(QuietOrder), new(input.TenantId, input.ActionId), outcome.Kind, outcome.Attempt,
                outcome.Result == null ? null : "a result", outcome.Error?.Code, input.Amount.ToString()));
    }
}

/// <summary>An action that returns no result; an earlier build returned <see cref="OrderResult"/>.</summary>
public class QuietOrder : ActionInput
{
    public int Amount { get; set; }
}
