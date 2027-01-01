using BTDB.BackendActions;
using BTDB.EventStoreLayer;
using BTDB.ODBLayer;
using BTDB.Replication.EventSourcing;

namespace BTDB.Replication.Node.Test;

public class Note
{
    [PrimaryKey(1)] public ulong Id { get; set; }
    public string Text { get; set; } = "";
}

public interface INoteTable : IRelation<Note>
{
    void Insert(Note note);
    bool RemoveById(ulong id);
    Note? FindByIdOrDefault(ulong id);
}

public class NoteAdded : EventWithResult<NoteResult>
{
    public string Text { get; set; } = "";
}

public class NoteResult
{
    public ulong Id { get; set; }
}

public sealed class NoteAddedHandler : IEventHandler<NoteAdded, NoteResult>
{
    public NoteResult? Validate(NoteAdded ev) => string.IsNullOrEmpty(ev.Text) ? throw new ArgumentException("A note has text.") : null;

    public NoteResult Consume(NoteAdded ev)
    {
        var note = new Note { Id = Ambient.AllocateId(), Text = ev.Text };
        Ambient.Relation<INoteTable>().Insert(note);
        return new() { Id = note.Id };
    }
}

/// <summary>An event type the tests hide from an older build.</summary>
public class NoteRemoved : PureEvent
{
    public ulong Id { get; set; }
}

public sealed class NoteRemovedHandler : IEventHandler<NoteRemoved>
{
    public void Consume(NoteRemoved ev) => Ambient.Relation<INoteTable>().RemoveById(ev.Id);
}

/// <summary>A build that lacks <see cref="NoteRemoved"/> and <see cref="PingAction"/>.</summary>
sealed class OlderBuildMapper : ITypeNameMapper
{
    readonly FullNameTypeMapper _inner = new();
    public string ToName(Type type) => _inner.ToName(type);
    public Type? ToType(string name) => name.Contains(nameof(NoteRemoved)) || name.Contains(nameof(PingAction)) ? null : _inner.ToType(name);
}

public class Shout : ActionInput<ShoutResult>
{
    public string Text { get; set; } = "";

    /// <summary>How many more times the handler shouts it again.</summary>
    public int Again { get; set; }
}

public class ShoutResult
{
    public string Text { get; set; } = "";
}

/// <summary>Resolved from each host's container using its generated DI factory, so each node has its own.</summary>
public sealed class ShoutHandler(BackendActions.BackendActions actions) : IActionHandler<Shout, ShoutResult>
{
    public readonly TaskCompletionSource<ActionOutcome<ShoutResult>> Finished = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Outcomes seen; written only in consumes, one at a time.</summary>
    public int Shouts;

    public Task<ActionResult<ShoutResult>> ExecuteAsync(Shout input, IActionContext context) =>
        Task.FromResult<ActionResult<ShoutResult>>(new ShoutResult { Text = input.Text.ToUpperInvariant() });

    public void OnFinished(Shout input, ActionOutcome<ShoutResult> outcome)
    {
        Shouts++;
        if (outcome.Kind == ActionOutcomeKind.Completed && input.Again > 0)
            actions.Enqueue(new Shout { Text = input.Text, Again = input.Again - 1 });
        else
            Finished.TrySetResult(outcome);
    }
}

public class RemoveNote : ActionInput
{
    public ulong NoteId { get; set; }
}

public sealed class RemoveNoteHandler : IConsumeActionHandler<RemoveNote>
{
    public void Consume(RemoveNote input) => Ambient.Relation<INoteTable>().RemoveById(input.NoteId);
}

public class PingAction : ActionInput
{
    public string Message { get; set; } = "";
}

public sealed class PingActionHandler : IActionHandler<PingAction>
{
    public readonly TaskCompletionSource<string> Ran = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task ExecuteAsync(PingAction input, IActionContext context)
    {
        Ran.TrySetResult(input.Message);
        return Task.CompletedTask;
    }
}

static class TestDomain
{
    public const ulong Generation = 1;

    public static BTDBNodeOptions Options(string clusterId = "test", NodeClusterOptions? cluster = null) => new()
    {
        ClusterId = clusterId,
        ApplicationGeneration = Generation,
        RelationNamespaces = ["BTDB.Replication.Node.Test"],
        Cluster = cluster,
        FlushToDisk = false
    };
}
