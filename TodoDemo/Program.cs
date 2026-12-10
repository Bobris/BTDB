using BTDB.Replication.Node;
using TodoDemo;

var builder = WebApplication.CreateBuilder(new WebApplicationOptions { Args = args, WebRootPath = "web/dist" });
var todoConfig = builder.Configuration.GetSection("Todo");

builder.Services.AddSingleton(todoConfig.Get<TodoOptions>() ?? new TodoOptions());
// One replicated database, the EventLog, backend actions, storage on disk or in Azure Blob Storage, readiness and the
// shared Data Protection key ring. Relations, event handlers and backend action handlers are discovered by
// BTDB.SourceGenerator.
builder.AddBTDBNode(new BTDBNodeOptions
{
    ClusterId = "todo",
    // Raise this with every change to persisted relations.
    ApplicationGeneration = 2
}, todoConfig);

var app = builder.Build();
app.UseBTDBNode(); // peer routes (hidden from proxied requests) and 503 while the node is not ready
app.MapBTDBHealthChecks();
app.MapTodoEndpoints();
if (app.Environment.WebRootPath is { } webRoot && File.Exists(Path.Combine(webRoot, "index.html")))
{
    // The built frontend; in development Vite serves it instead and proxies /api here.
    app.UseStaticFiles();
    app.MapFallbackToFile("index.html");
}
app.Run();

namespace TodoDemo
{
    /// <summary>Application settings in the "Todo" configuration section; node settings (DataDirectory, FlushToDisk,
    /// Cluster) are bound directly by <see cref="BTDBNodeHosting.AddBTDBNode"/>.</summary>
    public sealed class TodoOptions
    {
        /// <summary>How long a todo stays once done; zero keeps done todos until "Clear completed".</summary>
        public TimeSpan KeepDoneFor { get; set; } = TimeSpan.FromDays(1);
    }
}
