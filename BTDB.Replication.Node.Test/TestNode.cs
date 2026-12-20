using System.Net;
using System.Net.Sockets;
using BTDB.Replication.EventSourcing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BTDB.Replication.Node.Test;

/// <summary>One node over a content root that outlives it: a generic host for a single node, a web application on a
/// loopback port for a cluster node.</summary>
sealed class TestNode : IAsyncDisposable
{
    public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    TestNode(IHost host, Uri? address)
    {
        Host = host;
        Address = address;
    }

    public IHost Host { get; }
    public Uri? Address { get; }
    public IServiceProvider Services => Host.Services;
    public BTDBNode Node => Services.GetRequiredService<BTDBNode>();
    public ShoutHandler Shouts => Services.GetRequiredService<ShoutHandler>();

    /// <summary>The node asked its process to stop, so that its orchestrator starts it anew.</summary>
    public bool RestartRequested => Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping.IsCancellationRequested;

    public Task<EventPublisher> ReadyAsync() => Node.Ready.WaitAsync(Timeout);

    /// <param name="configureBuilder">Adjusts a cluster node's web application builder, such as its logging.</param>
    /// <param name="configureApp">Maps endpoints or adds middleware to a cluster node after <c>UseBTDBNode</c>.</param>
    public static async Task<TestNode> StartAsync(string contentRoot, BTDBNodeOptions options,
        Action<WebApplicationBuilder>? configureBuilder = null, Action<WebApplication>? configureApp = null)
    {
        Directory.CreateDirectory(contentRoot);
        IHost host;
        Uri? address = null;
        if (options.Cluster is { } cluster)
        {
            var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = contentRoot });
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls(cluster.PeerUrl);
            builder.AddBTDBNode(options);
            configureBuilder?.Invoke(builder);
            var app = builder.Build();
            app.UseBTDBNode();
            configureApp?.Invoke(app);
            host = app;
            address = new(cluster.PeerUrl);
        }
        else
        {
            var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                ContentRootPath = contentRoot, DisableDefaults = true
            });
            builder.AddBTDBNode(options);
            host = builder.Build();
        }
        await host.StartAsync();
        return new(host, address);
    }

    public static string FreeLoopbackUrl()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return $"http://127.0.0.1:{((IPEndPoint)listener.LocalEndpoint).Port}";
    }

    public async Task<ulong> AddNoteAsync(string text)
    {
        var publisher = await ReadyAsync();
        using (publisher.StartQuery())
            return (await Ambient.PublishAndWaitEventAsync(new NoteAdded { Text = text })).Id;
    }

    public async Task<string?> FindNoteAsync(ulong id)
    {
        var publisher = await ReadyAsync();
        using (publisher.StartQuery())
            return Ambient.Relation<INoteTable>().FindByIdOrDefault(id)?.Text;
    }

    /// <summary>Waits until <paramref name="read"/> returns something other than null.</summary>
    public static async Task<T> EventuallyAsync<T>(Func<Task<T?>> read, string what) where T : class
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (true)
        {
            if (await read() is { } value) return value;
            Assert.True(DateTime.UtcNow < deadline, $"Timed out waiting for {what}.");
            await Task.Delay(50);
        }
    }

    public async ValueTask DisposeAsync()
    {
        await Host.StopAsync();
        if (Host is IAsyncDisposable disposable) await disposable.DisposeAsync();
        else Host.Dispose();
    }
}

/// <summary>A directory removed after the test.</summary>
sealed class TempDirectory : IDisposable
{
    public string Path { get; } = Directory.CreateTempSubdirectory("btdb-node-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(Path, true); }
        catch (IOException) { }
    }
}
