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

    /// <summary>When this done todo goes away by itself; null while it is not done, or when done todos stay.</summary>
    public DateTime? RemoveAt { get; set; }

    /// <summary>The delayed <see cref="RemoveDoneTodo"/> action that removes it; 0 without one.</summary>
    public ulong RemovalAction { get; set; }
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

    /// <summary>How long the todo stays once done; zero keeps it. The publishing node sets it from its configuration,
    /// so every node that consumes the event schedules the same removal.</summary>
    public TimeSpan KeepDoneFor { get; set; }
}

public class TodoRemoved : EventWithResult<TodoResult>
{
    public ulong Id { get; set; }
}

/// <summary>Removes every done todo. Long work runs as a backend action: the leader gives it to some node's worker, and
/// its outcome is consumed on every node, so every node removes the same todos. Repeated clicks before it runs merge
/// into one action.</summary>
[BackendAction(MaxConcurrent = 1)]
public class ClearCompleted : ActionInput<ClearCompletedResult>, IActionInputUnificator
{
    public byte[]? GetUniqueKey() => [];
}

public class ClearCompletedResult
{
    public string Node { get; set; } = "";
}

/// <summary>Removes one todo a while after it was done. Enqueued delayed when the todo is checked and cancelled when it
/// is unchecked or removed before; runs directly in the consume once due, without a worker.</summary>
public class RemoveDoneTodo : ActionInput
{
    public ulong TodoId { get; set; }
}

public sealed class TodoHandlers(BackendActions actions) :
    IEventHandler<TodoAdded, TodoResult>,
    IEventHandler<TodoChanged, TodoResult>,
    IEventHandler<TodoRemoved, TodoResult>
{
    public const int MaxTitleLength = 200;

    public TodoResult? Validate(TodoAdded ev)
    {
        CheckTitle(ev.Title);
        return null;
    }

    public TodoResult Consume(TodoAdded ev)
    {
        var todo = new Todo { Id = Ambient.AllocateId(), Title = ev.Title.Trim(), CreatedAt = ev.When };
        Ambient.Relation<ITodoTable>().Insert(todo);
        return new() { Id = todo.Id };
    }

    public TodoResult? Validate(TodoChanged ev)
    {
        if (ev.Title != null) CheckTitle(ev.Title);
        return null;
    }

    public TodoResult Consume(TodoChanged ev)
    {
        var todos = Ambient.Relation<ITodoTable>();
        if (todos.FindByIdOrDefault(ev.Id) is not { } todo) return new() { Id = ev.Id, NotFound = true };
        if (ev.Title != null) todo.Title = ev.Title.Trim();
        if (ev.Done is { } done && done != todo.Done)
        {
            todo.Done = done;
            CancelRemoval(actions, todo);
            if (done) ScheduleRemoval(todo, ev.When, ev.KeepDoneFor);
        }
        todos.Update(todo);
        return new() { Id = todo.Id };
    }

    public TodoResult Consume(TodoRemoved ev)
    {
        var todos = Ambient.Relation<ITodoTable>();
        if (todos.FindByIdOrDefault(ev.Id) is not { } todo) return new() { Id = ev.Id, NotFound = true };
        CancelRemoval(actions, todo);
        todos.RemoveById(ev.Id);
        return new() { Id = ev.Id };
    }

    void ScheduleRemoval(Todo todo, DateTime now, TimeSpan keepDoneFor)
    {
        if (keepDoneFor <= TimeSpan.Zero) return;
        todo.RemoveAt = now + keepDoneFor;
        todo.RemovalAction = actions.Enqueue(new RemoveDoneTodo { TodoId = todo.Id }, startAt: todo.RemoveAt).ActionId;
    }

    internal static void CancelRemoval(BackendActions actions, Todo todo)
    {
        if (todo.RemovalAction != 0) actions.Cancel(new(0, todo.RemovalAction));
        todo.RemovalAction = 0;
        todo.RemoveAt = null;
    }

    static void CheckTitle(string title)
    {
        if (string.IsNullOrWhiteSpace(title)) throw new ArgumentException("A todo needs a title.");
        if (title.Trim().Length > MaxTitleLength) throw new ArgumentException($"A title has at most {MaxTitleLength} characters.");
    }
}

/// <summary>Runs on whichever node's worker the leader picks; <see cref="OnFinished"/> runs on every node.</summary>
public sealed class ClearCompletedHandler(BTDBNode node, BackendActions actions)
    : IActionHandler<ClearCompleted, ClearCompletedResult>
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
        var done = todos.Where(todo => todo.Done).ToList();
        foreach (var todo in done)
        {
            TodoHandlers.CancelRemoval(actions, todo);
            todos.RemoveById(todo.Id);
        }
        Ambient.Relation<ICleanupTable>().Upsert(new Cleanup
        {
            Id = 1, Node = outcome.Result?.Node ?? "", Removed = done.Count, At = Ambient.CurrentEvent!.When
        });
    }
}

/// <summary>Runs directly inside the consume once the delayed action is due, on every node, without a worker.</summary>
public sealed class RemoveDoneTodoHandler : IConsumeActionHandler<RemoveDoneTodo>
{
    public void Consume(RemoveDoneTodo input)
    {
        var todos = Ambient.Relation<ITodoTable>();
        if (todos.FindByIdOrDefault(input.TodoId) is not { Done: true } todo || todo.RemovalAction != input.ActionId) return;
        todos.RemoveById(todo.Id);
    }
}
