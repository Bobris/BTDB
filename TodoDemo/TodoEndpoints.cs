using System.Net.ServerSentEvents;
using System.Runtime.CompilerServices;
using BTDB.Replication.EventSourcing;
using BTDB.Replication.Node;
using Microsoft.AspNetCore.Http.HttpResults;

namespace TodoDemo;

/// <summary><paramref name="RemoveAt"/>: when this done todo goes away by itself, if it does.</summary>
public sealed record TodoDto(ulong Id, string Title, bool Done, DateTime CreatedAt, DateTime? RemoveAt);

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

        var todos = api.MapGroup("/todos")
            .WithBTDBQuery()
            .AddEndpointFilter(async (context, next) =>
            {
                try { return await next(context); }
                catch (ArgumentException invalid) { return TypedResults.BadRequest(invalid.Message); }
            });
        todos.MapGet("", List);
        todos.MapPost("", AddAsync);
        todos.MapPatch("/{id}", ChangeAsync);
        todos.MapDelete("/{id}", RemoveAsync);
        todos.MapPost("/clear-completed", ClearCompletedAsync);

        api.MapGet("/node", GetNode).AllowWhenNotReady();
        api.MapGet("/events", (BTDBNode node, CancellationToken cancellation) =>
            TypedResults.ServerSentEvents(ChangesAsync(node.Publisher!, cancellation)));
        // A real application lets only its admins read these.
        api.MapGet("/storage", (NodeStorageReport report, CancellationToken cancellation) => report.ReadAsync(cancellation))
            .AllowWhenNotReady();
        api.MapGet("/storage/versions", (NodeStorageReport report, CancellationToken cancellation) => report.ReadVersionsAsync(cancellation))
            .AllowWhenNotReady();
    }

    static TodoDto[] List() =>
        Ambient.Relation<ITodoTable>()
            .Select(todo => new TodoDto(todo.Id, todo.Title, todo.Done, todo.CreatedAt, todo.RemoveAt))
            .ToArray();

    static async Task<Created<TodoResult>> AddAsync(NewTodo todo, CancellationToken cancellation)
    {
        var result = await Ambient.PublishAndWaitEventAsync(new TodoAdded { Title = todo.Title ?? "" }, cancellation);
        return TypedResults.Created($"/api/todos/{result.Id}", result);
    }

    static async Task<Results<NoContent, NotFound>> ChangeAsync(ulong id, TodoChange change, TodoOptions options,
        CancellationToken cancellation)
    {
        var result = await Ambient.PublishAndWaitEventAsync(new TodoChanged
        {
            Id = id, Title = change.Title, Done = change.Done, KeepDoneFor = options.KeepDoneFor
        }, cancellation);
        return result.NotFound ? TypedResults.NotFound() : TypedResults.NoContent();
    }

    static async Task<Results<NoContent, NotFound>> RemoveAsync(ulong id, CancellationToken cancellation) =>
        (await Ambient.PublishAndWaitEventAsync(new TodoRemoved { Id = id }, cancellation)).NotFound
            ? TypedResults.NotFound()
            : TypedResults.NoContent();

    static async Task<Accepted> ClearCompletedAsync(BTDB.BackendActions.BackendActions actions, CancellationToken cancellation)
    {
        await actions.EnqueueAsync(new ClearCompleted(), cancellation: cancellation);
        return TypedResults.Accepted((string?)null);
    }

    static NodeInfo GetNode(BTDBNode node, NodeStorage storage)
    {
        CleanupDto? cleanup = null;
        if (node.Publisher is { } publisher)
            using (publisher.StartQuery())
                if (Ambient.Relation<ICleanupTable>().FindByIdOrDefault(1) is { } last)
                    cleanup = new(last.Node, last.Removed, last.At);
        return new(node.NodeId, node.Role.ToString(), node.IsReady, storage.Kind, storage.Location, cleanup);
    }

    /// <summary>"changed" after every batch consumed on this node, "ping" when nothing did for 20 s, so proxies keep
    /// the stream open.</summary>
    static async IAsyncEnumerable<SseItem<ulong>> ChangesAsync(EventPublisher publisher,
        [EnumeratorCancellation] CancellationToken cancellation)
    {
        var seen = publisher.LastAppliedEventId;
        yield return new(seen, "changed");
        while (!cancellation.IsCancellationRequested)
        {
            bool changed;
            using (var ping = CancellationTokenSource.CreateLinkedTokenSource(cancellation))
            {
                ping.CancelAfter(TimeSpan.FromSeconds(20));
                try
                {
                    await publisher.WaitForAppliedAsync(seen + 1, ping.Token);
                    changed = true;
                }
                catch (OperationCanceledException) when (!cancellation.IsCancellationRequested)
                {
                    changed = false;
                }
                catch (Exception error) when (cancellation.IsCancellationRequested || publisher.Completion.IsCompleted ||
                                              error.InnerException is EventConsumptionStoppedException)
                {
                    yield break;
                }
            }
            if (changed) seen = publisher.LastAppliedEventId;
            yield return new(seen, changed ? "changed" : "ping");
        }
    }
}
