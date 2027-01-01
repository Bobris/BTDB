using BTDB.EventStoreLayer;
using BTDB.KVDBLayer;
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
    internal sealed class BuildWithout(string hidden) : ITypeNameMapper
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

    public enum Touch
    {
        Enqueue, Start, Finish, Interrupt, Cancel, QueueDue, StartScheduled
    }

    /// <summary>An older build that restarted past the action's enqueue, or that has the input class without its handler,
    /// meets an event of an action type it does not register. It cannot apply what the newer build did, so it stops
    /// there; passing the event with its changes rolled back would leave a different history.</summary>
    [Theory]
    [InlineData(Touch.Enqueue)]
    [InlineData(Touch.Start)]
    [InlineData(Touch.Finish)]
    [InlineData(Touch.Interrupt)]
    [InlineData(Touch.Cancel)]
    [InlineData(Touch.QueueDue)]
    [InlineData(Touch.StartScheduled)]
    public async Task AnOlderBuildStopsAtAnEventOfAnActionTypeItDoesNotRegister(Touch touch)
    {
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var time = new TestTime();
        await using var newer = await Node.StartAsync(data, metadata, time);
        var id = await newer.Query(a => a.EnqueueAsync(new ProcessOrder { TenantId = 7, Amount = 5 },
            startAt: touch == Touch.QueueDue ? time.Now.UtcDateTime.AddMinutes(1) : null));
        var session = Guid.NewGuid();
        await newer.Publisher.PublishAsync(new CoordinatorActivated { Session = session });
        var start = new ActionsStarted
        {
            Session = session,
            Actions = [new() { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, WorkerSession = session }]
        };
        if (touch is Touch.Finish or Touch.Interrupt) await newer.Publisher.PublishAsync(start);
        var applied = newer.Publisher.LastAppliedEventId;
        var older = await Node.StartAsync(data, metadata, time, files: newer.CopyFiles(), testActions: false);
        Assert.Equal(applied, older.Publisher.LastAppliedEventId);

        time.Now = time.Now.AddMinutes(2);
        if (touch == Touch.Enqueue) await newer.Query(a => a.EnqueueAsync(new ProcessOrder { TenantId = 7, Amount = 6 }));
        else await newer.Publisher.PublishAsync(touch switch
        {
            Touch.Start => start,
            Touch.Finish => new ActionFinished
            {
                TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, Kind = ActionOutcomeKind.Completed,
                Result = new OrderResult { Text = "done" }
            },
            Touch.Interrupt => new ActionInterrupted { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1 },
            Touch.Cancel => new PlaceOrder { CancelTenantId = id.TenantId, CancelActionId = id.ActionId },
            Touch.QueueDue => new DelayedActionsDue
                { Actions = [new() { TenantId = id.TenantId, ActionId = id.ActionId }] },
            _ => new ScheduledActionStarted
            {
                Name = typeof(HourlyOrder).FullName!, NewLastRun = time.Now.UtcDateTime, Start = true
            }
        });

        var error = await Assert.ThrowsAsync<UnreadableEventDataException>(() => older.Publisher.Completion)
            .WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Contains(touch == Touch.StartScheduled ? nameof(HourlyOrder) : nameof(ProcessOrder), error.Message);
        Assert.Equal(applied, older.Publisher.LastAppliedEventId);
        try { await older.DisposeAsync(); }
        catch (UnreadableEventDataException) { }
    }

    /// <summary>A cancel request an older node cannot apply fails for its caller, before it is published: on a cluster
    /// whose every node lacks the type it would stop them all.</summary>
    [Fact]
    public async Task ACancelOfAnActionTypeTheNodeDoesNotRegisterIsNotPublished()
    {
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var time = new TestTime();
        await using var newer = await Node.StartAsync(data, metadata, time);
        var id = await newer.Query(a => a.EnqueueAsync(new ProcessOrder { TenantId = 7, Amount = 5 }));
        await using var older = await Node.StartAsync(data, metadata, time, files: newer.CopyFiles(), testActions: false);
        var bounds = await data.GetBoundsAsync();
        await Assert.ThrowsAsync<BTDBException>(() => older.Query(a => a.CancelAsync(id)));
        Assert.Equal(1ul, newer.Publisher.LastAppliedEventId);
        Assert.Equal(bounds, await data.GetBoundsAsync());
        Assert.False(older.Publisher.Completion.IsCompleted);
        Assert.Single(newer.Queued);
    }

    /// <summary>Removing a delayed action reads no input, so every node does it alike.</summary>
    [Fact]
    public async Task ACancelOfADelayedActionNeedsNoRegisteredType()
    {
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var time = new TestTime();
        await using var newer = await Node.StartAsync(data, metadata, time);
        var id = await newer.Query(a => a.EnqueueAsync(new ProcessOrder { TenantId = 7, Amount = 5 },
            startAt: time.Now.UtcDateTime.AddMinutes(1)));
        await using var older = await Node.StartAsync(data, metadata, time, files: newer.CopyFiles(), testActions: false);
        Assert.True(await older.Query(a => a.CancelAsync(id)));
        await newer.Publisher.WaitForAppliedAsync(2).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Empty(newer.Delayed);
        Assert.Empty(older.Delayed);
        Assert.Equal(newer.NativeTrl(), older.NativeTrl());
    }

    /// <summary>A build that dropped a handler but still registers the input class with the database reads the action,
    /// so it finishes it without a callback and goes on.</summary>
    [Fact]
    public async Task AnActionWithoutItsHandlerFinishesWithoutACallbackWhileItsInputCanBeRead()
    {
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var time = new TestTime();
        await using var earlier = await Node.StartAsync(data, metadata, time);
        var id = await earlier.Query(a => a.EnqueueAsync(new ProcessOrder { TenantId = 7, Amount = 5 }));
        await using var later = await Node.StartAsync(data, metadata, time, files: earlier.CopyFiles(), testActions: false);
        later.Objects.RegisterType(typeof(ProcessOrder));
        var session = Guid.NewGuid();
        await earlier.Publisher.PublishAsync(new CoordinatorActivated { Session = session });
        await earlier.Publisher.PublishAsync(new ActionsStarted
        {
            Session = session,
            Actions = [new() { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, WorkerSession = session }]
        });
        await earlier.Publisher.PublishAsync(new ActionFinished
            { TenantId = id.TenantId, ActionId = id.ActionId, Attempt = 1, Kind = ActionOutcomeKind.Completed });
        await later.Publisher.WaitForAppliedAsync(4).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Empty(later.Queued);
        Assert.Empty(later.Recorder.Outcomes);
        Assert.False(later.Publisher.Completion.IsCompleted);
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
