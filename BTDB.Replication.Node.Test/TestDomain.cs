using BTDB.BackendActions;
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

public class Shout : ActionInput<ShoutResult>
{
    public string Text { get; set; } = "";
}

[Generate]
public class ShoutResult
{
    public string Text { get; set; } = "";
}

/// <summary>Resolved from each host's container, so each node has its own.</summary>
public sealed class ShoutHandler : IActionHandler<Shout, ShoutResult>
{
    public readonly TaskCompletionSource<ActionOutcome<ShoutResult>> Finished = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task<ActionResult<ShoutResult>> ExecuteAsync(Shout input, IActionContext context) =>
        Task.FromResult<ActionResult<ShoutResult>>(new ShoutResult { Text = input.Text.ToUpperInvariant() });

    public void OnFinished(Shout input, ActionOutcome<ShoutResult> outcome) => Finished.TrySetResult(outcome);
}

static class TestDomain
{
    public const ulong Generation = 1;

    public static BTDBNodeOptions Options(string clusterId = "test", NodeClusterOptions? cluster = null) => new()
    {
        ClusterId = clusterId,
        ApplicationGeneration = Generation,
        Relations = [typeof(INoteTable)],
        Handlers = _ => new EventDispatcher().Register(new NoteAddedHandler()),
        Cluster = cluster,
        FlushToDisk = false
    };
}
