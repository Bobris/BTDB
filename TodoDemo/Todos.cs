using BTDB.BackendActions;
using BTDB.ODBLayer;
using BTDB.Replication.EventSourcing;
using BTDB.Replication.Node;

namespace TodoDemo;

public class Todo
{
    [PrimaryKey(1)] public ulong Id { get; set; }
    public string Title { get; set; } = "";
    public bool Done { get; set; }
    public DateTime CreatedAt { get; set; }
}

public interface ITodoTable : IRelation<Todo>
{
    void Insert(Todo todo);
    void Update(Todo todo);
    bool RemoveById(ulong id);
    Todo? FindByIdOrDefault(ulong id);
}

/// <summary>The last run of <see cref="ClearCompleted"/>; one row with ID 1.</summary>
public class Cleanup
{
    [PrimaryKey(1)] public ulong Id { get; set; }
    public string Node { get; set; } = "";
    public int Removed { get; set; }
    public DateTime At { get; set; }
}

public interface ICleanupTable : IRelation<Cleanup>
{
    Cleanup? FindByIdOrDefault(ulong id);
}

public class TodoResult
{
    public ulong Id { get; set; }
    public bool NotFound { get; set; }
}

public class TodoAdded : EventWithResult<TodoResult>
{
    public string Title { get; set; } = "";
}

/// <summary>Changes the title, the done flag or both; null leaves it as it is.</summary>
public class TodoChanged : EventWithResult<TodoResult>
{
    public ulong Id { get; set; }
    public string? Title { get; set; }
    public bool? Done { get; set; }
}

public class TodoRemoved : EventWithResult<TodoResult>
{
    public ulong Id { get; set; }
}

/// <summary>Removes every done todo. Long work runs as a backend action: the leader gives it to some node's worker, and
/// its outcome is consumed on every node, so every node removes the same todos.</summary>
[BackendAction(MaxConcurrent = 1)]
public class ClearCompleted : ActionInput<ClearCompletedResult>, IActionInputAggregator
{
    /// <summary>Clicks before it runs merge into one action.</summary>
    public byte[]? GetUniqueKey() => "clear-completed"u8.ToArray();

    public bool TryAggregate(IActionInputAggregator other) => true;
}

[BTDB.Generate]
public class ClearCompletedResult
{
    public string Node { get; set; } = "";
}

/// <summary>Tells this node's live clients that the todos changed, once a consumed batch is visible.</summary>
public sealed class TodoSignals
{
    readonly Lock _lock = new();
    TaskCompletionSource _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
    long _version;

    public long Version => Interlocked.Read(ref _version);

    public void Changed()
    {
        TaskCompletionSource changed;
        lock (_lock)
        {
            _version++;
            changed = _changed;
            _changed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        changed.TrySetResult();
    }

    /// <summary>Completes once <see cref="Version"/> moved past <paramref name="seen"/>.</summary>
    public Task WaitAsync(long seen, CancellationToken cancellation)
    {
        lock (_lock) return Version != seen ? Task.CompletedTask : _changed.Task.WaitAsync(cancellation);
    }

    /// <summary>Signals after the consuming batch commits; replay at startup signals nothing.</summary>
    internal void AfterCommit() => Ambient.RegisterPostCommit(Changed);
}

public sealed class TodoAddedHandler(TodoSignals signals) : IEventHandler<TodoAdded, TodoResult>
{
    public TodoResult? Validate(TodoAdded ev)
    {
        TodoDomain.CheckTitle(ev.Title);
        return null;
    }

    public TodoResult Consume(TodoAdded ev)
    {
        var todo = new Todo { Id = Ambient.AllocateId(), Title = ev.Title.Trim(), CreatedAt = ev.When };
        Ambient.Relation<ITodoTable>().Insert(todo);
        signals.AfterCommit();
        return new() { Id = todo.Id };
    }
}

public sealed class TodoChangedHandler(TodoSignals signals) : IEventHandler<TodoChanged, TodoResult>
{
    public TodoResult? Validate(TodoChanged ev)
    {
        if (ev.Title != null) TodoDomain.CheckTitle(ev.Title);
        return null;
    }

    public TodoResult Consume(TodoChanged ev)
    {
        var todos = Ambient.Relation<ITodoTable>();
        if (todos.FindByIdOrDefault(ev.Id) is not { } todo) return new() { Id = ev.Id, NotFound = true };
        if (ev.Title != null) todo.Title = ev.Title.Trim();
        if (ev.Done is { } done) todo.Done = done;
        todos.Update(todo);
        signals.AfterCommit();
        return new() { Id = todo.Id };
    }
}

public sealed class TodoRemovedHandler(TodoSignals signals) : IEventHandler<TodoRemoved, TodoResult>
{
    public TodoResult? Validate(TodoRemoved ev) => null;

    public TodoResult Consume(TodoRemoved ev)
    {
        if (!Ambient.Relation<ITodoTable>().RemoveById(ev.Id)) return new() { Id = ev.Id, NotFound = true };
        signals.AfterCommit();
        return new() { Id = ev.Id };
    }
}

/// <summary>Runs on whichever node's worker the leader picks; <see cref="OnFinished"/> runs on every node.</summary>
public sealed class ClearCompletedHandler(BTDBNode node, TodoSignals signals) : IActionHandler<ClearCompleted, ClearCompletedResult>
{
    public async Task<ActionResult<ClearCompletedResult>> ExecuteAsync(ClearCompleted input, IActionContext context)
    {
        await Task.Delay(TimeSpan.FromSeconds(1), context.Cancellation); // stands for real work
        return new ClearCompletedResult { Node = node.NodeId };
    }

    public void OnFinished(ClearCompleted input, ActionOutcome<ClearCompletedResult> outcome)
    {
        if (outcome.Kind != ActionOutcomeKind.Completed) return;
        var todos = Ambient.Relation<ITodoTable>();
        var done = todos.Where(todo => todo.Done).Select(todo => todo.Id).ToList();
        foreach (var id in done) todos.RemoveById(id);
        Ambient.Relation<ICleanupTable>().Upsert(new Cleanup
        {
            Id = 1, Node = outcome.Result?.Node ?? "", Removed = done.Count, At = Ambient.CurrentEvent!.When
        });
        signals.AfterCommit();
    }
}

public static class TodoDomain
{
    /// <summary>Raise this with every change to persisted relations.</summary>
    public const ulong ApplicationGeneration = 1;

    public const int MaxTitleLength = 200;

    public static readonly Type[] Relations = [typeof(ITodoTable), typeof(ICleanupTable)];

    public static EventDispatcher CreateDispatcher(TodoSignals signals) => new EventDispatcher()
        .Register(new TodoAddedHandler(signals))
        .Register(new TodoChangedHandler(signals))
        .Register(new TodoRemovedHandler(signals));

    internal static void CheckTitle(string title)
    {
        if (string.IsNullOrWhiteSpace(title)) throw new ArgumentException("A todo needs a title.");
        if (title.Trim().Length > MaxTitleLength) throw new ArgumentException($"A title has at most {MaxTitleLength} characters.");
    }
}
