using BTDB.Replication.Node;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.FileProviders;
using TodoDemo;

var builder = WebApplication.CreateBuilder(args);
var options = builder.Configuration.GetSection("Todo").Get<TodoOptions>() ?? new TodoOptions();

builder.Services.AddSingleton<TodoSignals>();
builder.Services.AddSingleton<ClearCompletedHandler>(); // generated action handlers come from the container
// One replicated database, the EventLog, backend actions, storage on disk or in Azure Blob Storage, readiness and the
// shared Data Protection key ring.
builder.AddBTDBNode(new BTDBNodeOptions
{
    ClusterId = "todo",
    ApplicationGeneration = TodoDomain.ApplicationGeneration,
    Relations = TodoDomain.Relations,
    Handlers = services => TodoDomain.CreateDispatcher(services.GetRequiredService<TodoSignals>()),
    DataDirectory = options.DataDirectory,
    Cluster = options.Cluster,
    FlushToDisk = options.FlushToDisk
});

var app = builder.Build();
app.UseBTDBNode(); // in a cluster: the peer routes, kept from proxied requests
// Liveness runs no checks: a node that is restoring or catching up must not be killed for it.
app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = check => check.Tags.Contains("ready") });
app.MapTodoEndpoints();
var webRoot = Path.GetFullPath(options.WebRoot, builder.Environment.ContentRootPath);
if (File.Exists(Path.Combine(webRoot, "index.html")))
{
    // The built frontend; in development Vite serves it instead and proxies /api here.
    var files = new PhysicalFileProvider(webRoot);
    app.UseStaticFiles(new StaticFileOptions { FileProvider = files });
    app.MapFallbackToFile("index.html", new StaticFileOptions { FileProvider = files });
}
app.Run();

namespace TodoDemo
{
    /// <summary>The "Todo" configuration section.</summary>
    public sealed class TodoOptions
    {
        /// <summary>This node's own directory, relative to the content root.</summary>
        public string DataDirectory { get; set; } = "data";

        public bool FlushToDisk { get; set; } = true;

        /// <summary>Unset for a single node.</summary>
        public NodeClusterOptions? Cluster { get; set; }

        /// <summary>The built frontend.</summary>
        public string WebRoot { get; set; } = "web/dist";
    }
}
