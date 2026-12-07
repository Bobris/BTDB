using System.Net.ServerSentEvents;
using System.Runtime.CompilerServices;
using BTDB.Replication.EventSourcing;
using BTDB.Replication.Node;
using Microsoft.AspNetCore.Http.HttpResults;

namespace TodoDemo;

public sealed record TodoDto(ulong Id, string Title, bool Done, DateTime CreatedAt);

public sealed record NewTodo(string Title);

/// <summary>Null leaves the field as it is.</summary>
public sealed record TodoChange(string? Title, bool? Done);

public sealed record CleanupDto(string Node, int Removed, DateTime At);

/// <summary>The node that answered: its ID and replication role, where its storage is, and the last cleanup.</summary>
public sealed record NodeInfo(string Node, string Role, bool Ready, string StorageKind, string StorageLocation, CleanupDto? LastCleanup);

public static class TodoEndpoints
{
    public static void MapTodoEndpoints(this IEndpointRouteBuilder app)
    {
        var api = app.MapGroup("/api");
        api.MapGet("/todos", ListAsync);
        api.MapPost("/todos", AddAsync);
        api.MapPatch("/todos/{id}", ChangeAsync);
        api.MapDelete("/todos/{id}", RemoveAsync);
        api.MapPost("/todos/clear-completed", ClearCompletedAsync);
        api.MapGet("/node", NodeAsync);
        api.MapGet("/events", (TodoSignals signals, CancellationToken cancellation) =>
            TypedResults.ServerSentEvents(ChangesAsync(signals, cancellation)));
        // A real application lets only its admins read these.
        api.MapGet("/storage", (NodeStorageReport report, CancellationToken cancellation) => report.ReadAsync(cancellation));
        api.MapGet("/storage/versions", (NodeStorageReport report, CancellationToken cancellation) => report.ReadVersionsAsync(cancellation));
    }

    static async Task<TodoDto[]> ListAsync(BTDBNode node, CancellationToken cancellation)
    {
        var publisher = await node.Ready.WaitAsync(cancellation);
        using (publisher.StartQuery())
            return Ambient.Relation<ITodoTable>().Select(todo => new TodoDto(todo.Id, todo.Title, todo.Done, todo.CreatedAt)).ToArray();
    }

    static async Task<Results<Created<TodoResult>, BadRequest<string>>> AddAsync(NewTodo todo, BTDBNode node, CancellationToken cancellation)
    {
        var publisher = await node.Ready.WaitAsync(cancellation);
        try
        {
            using (publisher.StartQuery())
            {
                var result = await Ambient.PublishAndWaitEventAsync(new TodoAdded { Title = todo.Title ?? "" }, cancellation);
                return TypedResults.Created($"/api/todos/{result.Id}", result);
            }
        }
        catch (ArgumentException invalid)
        {
            return TypedResults.BadRequest(invalid.Message);
        }
    }

    static async Task<Results<NoContent, NotFound, BadRequest<string>>> ChangeAsync(ulong id, TodoChange change, BTDBNode node,
        CancellationToken cancellation)
    {
        var publisher = await node.Ready.WaitAsync(cancellation);
        try
        {
            using (publisher.StartQuery())
            {
                var result = await Ambient.PublishAndWaitEventAsync(new TodoChanged { Id = id, Title = change.Title, Done = change.Done },
                    cancellation);
                return result.NotFound ? TypedResults.NotFound() : TypedResults.NoContent();
            }
        }
        catch (ArgumentException invalid)
        {
            return TypedResults.BadRequest(invalid.Message);
        }
    }

    static async Task<Results<NoContent, NotFound>> RemoveAsync(ulong id, BTDBNode node, CancellationToken cancellation)
    {
        var publisher = await node.Ready.WaitAsync(cancellation);
        using (publisher.StartQuery())
            return (await Ambient.PublishAndWaitEventAsync(new TodoRemoved { Id = id }, cancellation)).NotFound
                ? TypedResults.NotFound()
                : TypedResults.NoContent();
    }

    static async Task<Accepted> ClearCompletedAsync(BTDBNode node, BTDB.BackendActions.BackendActions actions,
        CancellationToken cancellation)
    {
        var publisher = await node.Ready.WaitAsync(cancellation);
        using (publisher.StartQuery())
            await actions.EnqueueAsync(new ClearCompleted(), cancellation: cancellation);
        return TypedResults.Accepted((string?)null);
    }

    static NodeInfo NodeAsync(BTDBNode node, NodeStorage storage)
    {
        CleanupDto? cleanup = null;
        if (node.Publisher is { } publisher)
            using (publisher.StartQuery())
                if (Ambient.Relation<ICleanupTable>().FindByIdOrDefault(1) is { } last)
                    cleanup = new(last.Node, last.Removed, last.At);
        return new(node.NodeId, node.Role.ToString(), node.Publisher != null, storage.Kind, storage.Location, cleanup);
    }

    /// <summary>"changed" after every batch that changed the todos on this node, "ping" when nothing did for 20 s, so
    /// proxies keep the stream open.</summary>
    static async IAsyncEnumerable<SseItem<long>> ChangesAsync(TodoSignals signals, [EnumeratorCancellation] CancellationToken cancellation)
    {
        var seen = signals.Version;
        yield return new(seen, "changed");
        while (true)
        {
            var stopped = false;
            var changed = false;
            try
            {
                var wait = signals.WaitAsync(seen, cancellation);
                changed = await Task.WhenAny(wait, Task.Delay(TimeSpan.FromSeconds(20), cancellation)) == wait && wait.IsCompletedSuccessfully;
                cancellation.ThrowIfCancellationRequested();
            }
            catch (OperationCanceledException)
            {
                stopped = true;
            }
            if (stopped) yield break;
            if (changed) seen = signals.Version;
            yield return new(seen, changed ? "changed" : "ping");
        }
    }
}
