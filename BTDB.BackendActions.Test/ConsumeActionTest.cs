using BTDB.KVDBLayer;
using BTDB.ODBLayer;
using BTDB.Replication;
using BTDB.Replication.EventSourcing;
using Xunit;

namespace BTDB.BackendActions.Test;

public class ExpireEntry : ActionInput
{
    public ulong EntryId { get; set; }
    public bool Fail { get; set; }
}

public sealed class ExpireEntryHandler : IConsumeActionHandler<ExpireEntry>
{
    public readonly List<(ulong ActionId, ulong EntryId)> Consumed = new();

    public void Consume(ExpireEntry input)
    {
        if (input.Fail) throw new InvalidOperationException("Boom");
        Consumed.Add((input.ActionId, input.EntryId));
    }
}

public class UnmarkedResult
{
    public string Value { get; set; } = "";
}

public class ProduceUnmarked : ActionInput<UnmarkedResult>
{
    public string Text { get; set; } = "";
}

public sealed class ProduceUnmarkedHandler : IActionHandler<ProduceUnmarked, UnmarkedResult>
{
    public Task<ActionResult<UnmarkedResult>> ExecuteAsync(ProduceUnmarked input, IActionContext context) =>
        Task.FromResult<ActionResult<UnmarkedResult>>(new UnmarkedResult { Value = input.Text });
}

public class ConsumeActionTest
{
    [Fact]
    public async Task DelayedConsumeOnlyActionRunsDirectlyOnDueWithoutQueueingOrWorker()
    {
        var time = new TestTime();
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var handler = new ExpireEntryHandler();
        var failures = new List<(QualifiedActionId Id, ActionOutcomeKind Kind, string Message)>();
        var actions = new BackendActions
        {
            OnFinishedFailed = (id, kind, ex) => failures.Add((id, kind, ex.Message))
        }.Register(handler);

        using var files = new InMemoryFileCollection();
        using var kv = await BTreeKeyValueDB.OpenAsync(new KeyValueDBOptions
        {
            FileCollection = files, RequireExplicitTransactions = true, CompactorScheduler = null,
            Compression = new NoCompressionStrategy()
        });
        using var db = new ObjectDB();
        db.Open(kv, false, new DBOptions().WithoutAutoRegistrationOfRelations());
        actions.RegisterTypes(db);
        await db.InitializeRelations([.. BackendActions.RelationTypes]);
        var dispatcher = new EventDispatcher();
        actions.RegisterEvents(dispatcher);
        await using var publisher = new EventPublisher(db, data, metadata, dispatcher, new() { TimeProvider = time });
        await publisher.StartAsync();

        var dueAt = time.GetUtcNow().UtcDateTime.AddMinutes(5);
        QualifiedActionId kept, cancelled, failing, immediate;
        using (publisher.StartQuery())
        {
            kept = await actions.EnqueueAsync(new ExpireEntry { EntryId = 10 }, startAt: dueAt);
            cancelled = await actions.EnqueueAsync(new ExpireEntry { EntryId = 20 }, startAt: dueAt);
            failing = await actions.EnqueueAsync(new ExpireEntry { EntryId = 30, Fail = true }, startAt: dueAt);
            Assert.True(await actions.CancelAsync(cancelled));
            immediate = await actions.EnqueueAsync(new ExpireEntry { EntryId = 40 });
            Assert.Empty(Ambient.Relation<IQueuedActions>());
        }

        // Immediate consume-only action ran right inside ActionEnqueued without queueing.
        Assert.Equal([(immediate.ActionId, 40ul)], handler.Consumed);

        time.Now = time.Now.AddMinutes(6);
        await publisher.PublishAsync(new DelayedActionsDue
        {
            Actions =
            [
                new() { TenantId = failing.TenantId, ActionId = failing.ActionId },
                new() { TenantId = kept.TenantId, ActionId = kept.ActionId },
                new() { TenantId = cancelled.TenantId, ActionId = cancelled.ActionId }
            ]
        });

        Assert.Equal([(immediate.ActionId, 40ul), (kept.ActionId, 10ul)], handler.Consumed);
        var failure = Assert.Single(failures);
        Assert.Equal((failing, ActionOutcomeKind.Completed, "Boom"), failure);
        using (publisher.StartQuery())
        {
            Assert.Empty(Ambient.Relation<IQueuedActions>());
            Assert.Empty(Ambient.Relation<IDelayedActions>());
        }
    }

    [Fact]
    public void RegisterGeneratedDiscoversConsumeOnlyHandlersAndServiceFactories()
    {
        var actions = new BackendActions().RegisterGenerated(include: type =>
            type == typeof(ExpireEntryHandler) || type == typeof(ProduceUnmarkedHandler));
        Assert.True(actions.TypeOf(typeof(ExpireEntry).FullName!)!.ConsumeOnly);
        Assert.NotNull(actions.TypeOf(typeof(ProduceUnmarked).FullName!));
        var generated = Assert.Single(GeneratedActions.All, a => a.HandlerType == typeof(GeneratedPlainHandler));
        Assert.NotNull(generated.CreateFromServices);
        var instance = Assert.IsType<GeneratedPlainHandler>(generated.CreateFromServices!(new StringProvider("di")));
        Assert.Equal("di", instance.Prefix);
    }

    [Fact]
    public async Task ActionResultTypeWithoutGenerateAttributeSerializesInEvents()
    {
        var data = new MemoryTopic("data");
        var metadata = new InMemoryVersionedBlob();
        var actions = new BackendActions().Register(new ProduceUnmarkedHandler());
        using var files = new InMemoryFileCollection();
        using var kv = await BTreeKeyValueDB.OpenAsync(new KeyValueDBOptions
        {
            FileCollection = files, RequireExplicitTransactions = true, CompactorScheduler = null,
            Compression = new NoCompressionStrategy()
        });
        using var db = new ObjectDB();
        db.Open(kv, false, new DBOptions().WithoutAutoRegistrationOfRelations());
        actions.RegisterTypes(db);
        await db.InitializeRelations([.. BackendActions.RelationTypes]);
        var dispatcher = new EventDispatcher();
        actions.RegisterEvents(dispatcher);
        await using var publisher = new EventPublisher(db, data, metadata, dispatcher);
        await publisher.StartAsync();

        // ActionFinished carries UnmarkedResult in its object? Result field; serialize + deserialize verifies metadata.
        await publisher.PublishAsync(new ActionFinished
        {
            TenantId = 0, ActionId = 1, Attempt = 1, Kind = ActionOutcomeKind.Completed,
            Result = new UnmarkedResult { Value = "auto-generated" }
        });
        Assert.Equal(1ul, publisher.LastAppliedEventId);
    }

    sealed class StringProvider(string value) : IServiceProvider
    {
        public object? GetService(Type serviceType) => serviceType == typeof(string) ? value : null;
    }
}
