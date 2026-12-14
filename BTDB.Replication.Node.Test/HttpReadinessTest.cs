using System.Diagnostics;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using BTDB.Replication.EventSourcing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace BTDB.Replication.Node.Test;

public class HttpReadinessTest
{
    [Fact]
    public async Task NotReadyNodeReturns503ForApplicationRoutesWhileKeepingHealthChecksAndExemptRoutesAvailable()
    {
        using var root = new TempDirectory();
        var shared = Path.Combine(root.Path, "shared");
        // Hold the leader lease with an empty database so the cluster node cannot start its application or become ready.
        using var holder = new FileSystemLeaderStorage(Path.Combine(shared, "leader"), TimeSpan.FromMinutes(1),
            NodeStorage.InitialLeaderJson("test"), flushToDisk: false);
        Assert.NotNull(await holder.AcquireAsync(CancellationToken.None));

        var peerUrl = TestNode.FreeLoopbackUrl();
        var nodeRoot = Path.Combine(root.Path, "node-1");
        Directory.CreateDirectory(nodeRoot);
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = nodeRoot });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(peerUrl);
        builder.AddBTDBNode(TestDomain.Options(cluster: new()
        {
            NodeId = "node-1", PeerUrl = peerUrl, PeerKey = "test-peer-key", SharedDirectory = shared
        }));
        var app = builder.Build();
        app.UseBTDBNode("/internal");
        app.MapBTDBHealthChecks();
        app.MapBTDBStorageEndpoints("/api/storage");
        app.MapBTDBStorageEndpoints("/api/protected-storage", allowWhenNotReady: false);
        app.MapHealthChecks("/health/manual-live", new HealthCheckOptions { Predicate = _ => false });
        app.MapGet("/api/ping", () => "pong");
        app.MapGet("/api/notes", () => Ambient.Relation<INoteTable>().Count).WithBTDBQuery();
        app.MapGet("/api/query-allowed", () => Ambient.Relation<INoteTable>().Count).WithBTDBQuery().AllowWhenNotReady();
        app.MapGet("/api/status", (BTDBNode node) => node.IsReady ? "ready" : "not-ready").AllowWhenNotReady();
        app.MapGet("/api/cluster", (BTDBNode node) => node.GetClusterStatus()).AllowWhenNotReady();
        app.MapGet("/internal/ping", () => "peer-pong");

        await app.StartAsync();
        try
        {
            using var client = new HttpClient { BaseAddress = new(peerUrl) };
            var ping503 = await client.GetAsync("/api/ping");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, ping503.StatusCode);
            Assert.Equal("no-store", ping503.Headers.CacheControl?.ToString());
            Assert.Equal("1", ping503.Headers.RetryAfter?.ToString());
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/notes")).StatusCode);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/query-allowed")).StatusCode);

            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/live")).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/manual-live")).StatusCode);
            var ready = await client.GetAsync("/health/ready");
            Assert.Equal(HttpStatusCode.ServiceUnavailable, ready.StatusCode);
            Assert.Equal("Unhealthy", await ready.Content.ReadAsStringAsync());

            var status = await client.GetAsync("/api/status");
            Assert.Equal(HttpStatusCode.OK, status.StatusCode);
            Assert.Equal("not-ready", await status.Content.ReadAsStringAsync());

            // Storage report endpoints stay reachable while not ready and serialize through BTDBNodeJsonContext.
            var storageResponse = await client.GetAsync("/api/storage");
            Assert.Equal(HttpStatusCode.OK, storageResponse.StatusCode);
            var report = await storageResponse.Content.ReadFromJsonAsync(BTDBNodeJsonContext.Default.StorageReportDto);
            Assert.NotNull(report);
            Assert.Equal("node-1", report.Node);

            var versionsResponse = await client.GetAsync("/api/storage/versions");
            Assert.Equal(HttpStatusCode.OK, versionsResponse.StatusCode);
            var versions = await versionsResponse.Content.ReadFromJsonAsync(BTDBNodeJsonContext.Default.StorageVersionsDto);
            Assert.NotNull(versions);
            Assert.False(versions.Supported);

            // Storage endpoints mapped with allowWhenNotReady: false stay behind the 503 readiness gate.
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/protected-storage")).StatusCode);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/protected-storage/versions")).StatusCode);

            // Cluster status works safely even while not ready and serializes through BTDBNodeJsonContext.
            var clusterStatus = await client.GetFromJsonAsync("/api/cluster", BTDBNodeJsonContext.Default.NodeClusterStatusDto);
            Assert.NotNull(clusterStatus);
            Assert.Equal("node-1", clusterStatus.NodeId);
            Assert.False(clusterStatus.Ready);
            Assert.True(clusterStatus.Settling);
            Assert.Empty(clusterStatus.LiveNodeIds);
            Assert.Equal(0ul, clusterStatus.LastAppliedEventId);

            using var proxied = new HttpRequestMessage(HttpMethod.Post, "/_btdb/replication");
            proxied.Headers.Add("X-Forwarded-For", "203.0.113.9");
            Assert.Equal(HttpStatusCode.NotFound, (await client.SendAsync(proxied)).StatusCode);

            // Application peer-only routes enforce Bearer <PeerKey> and X-Forwarded-For even while not ready.
            Assert.Equal(HttpStatusCode.Unauthorized, (await client.GetAsync("/internal/ping")).StatusCode);
            using (var wrongKey = new HttpRequestMessage(HttpMethod.Get, "/internal/ping"))
            {
                wrongKey.Headers.Authorization = new AuthenticationHeaderValue("Bearer", "wrong-key");
                Assert.Equal(HttpStatusCode.Unauthorized, (await client.SendAsync(wrongKey)).StatusCode);
            }
            var peerHttp = app.Services.GetRequiredService<BTDBPeerHttp>();
            var peerReply = await peerHttp.Client.GetAsync(BTDBPeerHttp.BuildUri(peerUrl, "/internal/ping"));
            Assert.Equal(HttpStatusCode.OK, peerReply.StatusCode);
            Assert.Equal("peer-pong", await peerReply.Content.ReadAsStringAsync());
            using (var proxiedPeer = new HttpRequestMessage(HttpMethod.Get, BTDBPeerHttp.BuildUri(peerUrl, "/internal/ping")))
            {
                proxiedPeer.Headers.Add("X-Forwarded-For", "203.0.113.9");
                Assert.Equal(HttpStatusCode.NotFound, (await peerHttp.Client.SendAsync(proxiedPeer)).StatusCode);
            }
            using (var forwardedPeer = new HttpRequestMessage(HttpMethod.Get, BTDBPeerHttp.BuildUri(peerUrl, "/internal/ping")))
            {
                forwardedPeer.Headers.Add("Forwarded", "for=203.0.113.9");
                Assert.Equal(HttpStatusCode.NotFound, (await peerHttp.Client.SendAsync(forwardedPeer)).StatusCode);
            }
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }

    [Fact]
    public async Task ReadyNodeServesApplicationAndWithBTDBQueryEndpoints()
    {
        using var root = new TempDirectory();
        var url = TestNode.FreeLoopbackUrl();
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = root.Path });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(url);
        builder.AddBTDBNode(TestDomain.Options());
        var app = builder.Build();
        app.UseBTDBNode("/internal");
        app.MapBTDBHealthChecks();
        app.MapBTDBStorageEndpoints("/api/storage");
        app.MapBTDBStorageEndpoints("/api/protected-storage", allowWhenNotReady: false);
        app.MapGet("/api/ping", () => "pong");
        app.MapGet("/api/cluster", (BTDBNode node) => node.GetClusterStatus());
        app.MapGet("/internal/ping", () => "peer-pong");
        var notes = app.MapGroup("/api/notes").WithBTDBQuery();
        notes.MapPost("", async (string text, CancellationToken cancellation) =>
            (await Ambient.PublishAndWaitEventAsync(new NoteAdded { Text = text }, cancellation)).Id);
        notes.MapGet("/{id}", (ulong id) => Ambient.Relation<INoteTable>().FindByIdOrDefault(id)?.Text);

        await app.StartAsync();
        try
        {
            var node = app.Services.GetRequiredService<BTDBNode>();
            // Ready completes only once IsReady is already true (no 503 window after awaiting Ready).
            await node.Ready.WaitAsync(TestNode.Timeout);
            Assert.True(node.IsReady);

            using var client = new HttpClient { BaseAddress = new(url) };
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/live")).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/ready")).StatusCode);
            Assert.Equal("pong", await client.GetStringAsync("/api/ping"));
            // Single-node mode always answers 404 on peer-only prefixes.
            Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync("/internal/ping")).StatusCode);

            var storage = await client.GetFromJsonAsync("/api/storage", BTDBNodeJsonContext.Default.StorageReportDto);
            Assert.NotNull(storage);
            Assert.Equal(BTDBNodeHosting.SingleNode, storage.Node);
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/api/protected-storage")).StatusCode);

            var post = await client.PostAsync("/api/notes?text=hello", null);
            Assert.Equal(HttpStatusCode.OK, post.StatusCode);
            var id = await post.Content.ReadFromJsonAsync<ulong>();
            Assert.Equal("hello", await client.GetStringAsync($"/api/notes/{id}"));

            var clusterStatus = await client.GetFromJsonAsync("/api/cluster", BTDBNodeJsonContext.Default.NodeClusterStatusDto);
            Assert.NotNull(clusterStatus);
            Assert.Equal(BTDBNodeHosting.SingleNode, clusterStatus.NodeId);
            Assert.Equal(ReplicationNodeRole.Leader.ToString(), clusterStatus.Role);
            Assert.True(clusterStatus.Ready);
            Assert.Equal(BTDBNodeHosting.SingleNode, clusterStatus.LeaderNodeId);
            Assert.Equal([BTDBNodeHosting.SingleNode], clusterStatus.LiveNodeIds);
            Assert.True(clusterStatus.LastAppliedEventId >= 1);
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }

    [Fact]
    public async Task HttpGateReturns503UntilInitializersComplete()
    {
        using var root = new TempDirectory();
        var url = TestNode.FreeLoopbackUrl();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = root.Path });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(url);
        builder.AddBTDBNode(TestDomain.Options());
        builder.Services.AddBTDBNodeInitializer(async (_, publisher, cancellation) =>
        {
            entered.TrySetResult();
            await release.Task.WaitAsync(cancellation);
            await publisher.PublishAndWaitAsync(new NoteAdded { Text = "initialized" }, cancellation);
        });
        var app = builder.Build();
        app.UseBTDBNode();
        app.MapBTDBHealthChecks();
        app.MapGet("/api/notes", () => Ambient.Relation<INoteTable>().Select(n => n.Text).ToArray()).WithBTDBQuery();

        await app.StartAsync();
        try
        {
            await entered.Task.WaitAsync(TestNode.Timeout);
            using var client = new HttpClient { BaseAddress = new(url) };
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/notes")).StatusCode);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/health/ready")).StatusCode);

            release.SetResult();
            await app.Services.GetRequiredService<BTDBNode>().WaitUntilReadyAsync().WaitAsync(TestNode.Timeout);
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/ready")).StatusCode);
            var notes = await client.GetFromJsonAsync<string[]>("/api/notes");
            Assert.NotNull(notes);
            Assert.Equal(["initialized"], notes);
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }

    /// <summary>The server waits for open responses before the node itself stops, up to the host's shutdown timeout.</summary>
    [Theory]
    [InlineData(null)]
    [InlineData(20)]
    public async Task StoppingHostDoesNotWaitForAnOpenStreamOfChanges(int? heartbeatSeconds)
    {
        using var root = new TempDirectory();
        var url = TestNode.FreeLoopbackUrl();
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = root.Path });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(url);
        builder.AddBTDBNode(TestDomain.Options());
        var app = builder.Build();
        app.UseBTDBNode();
        app.MapGet("/api/changes", async (BTDBNode node, HttpResponse response, CancellationToken cancellation) =>
        {
            TimeSpan? heartbeat = heartbeatSeconds is { } seconds ? TimeSpan.FromSeconds(seconds) : null;
            await foreach (var change in node.WatchChangesAsync(heartbeat, cancellation))
            {
                await response.WriteAsync($"{change.EventId}\n", cancellation);
                await response.Body.FlushAsync(cancellation);
            }
        });

        await app.StartAsync();
        try
        {
            await app.Services.GetRequiredService<BTDBNode>().WaitUntilReadyAsync().WaitAsync(TestNode.Timeout);
            using var client = new HttpClient { BaseAddress = new(url) };
            using var changes = new StreamReader(await client.GetStreamAsync("/api/changes"));
            Assert.NotNull(await changes.ReadLineAsync().WaitAsync(TestNode.Timeout));

            var started = Stopwatch.GetTimestamp();
            await app.StopAsync();
            var stopped = Stopwatch.GetElapsedTime(started);
            Assert.True(stopped < TimeSpan.FromSeconds(5), $"The stop took {stopped}.");
            await changes.ReadToEndAsync().WaitAsync(TestNode.Timeout); // the response ended, it was not aborted
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }

    [Fact]
    public async Task AttributeQueryMiddlewareEndpointsAndExceptionMappingWork()
    {
        using var root = new TempDirectory();
        var url = TestNode.FreeLoopbackUrl();
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = root.Path });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(url);
        builder.AddBTDBNode(TestDomain.Options());
        var app = builder.Build();
        app.UseBTDBNode();
        app.MapBTDBHealthChecks();
        app.MapBTDBClusterStatusEndpoint("/api/cluster");
        app.MapBTDBActionsOverviewEndpoint("/api/actions/overview");
        // Uses [BTDBQuery] metadata directly (same mechanism MVC controllers / SignalR / gRPC use) without .WithBTDBQuery().
        app.MapGet("/api/attr-notes", [BTDBQuery] () => Ambient.Relation<INoteTable>().Count);
        app.MapPost("/api/notes", async (string text, CancellationToken cancellation) =>
            (await Ambient.PublishAndWaitEventAsync(new NoteAdded { Text = text }, cancellation)).Id)
            .WithBTDBQuery()
            .WithBTDBExceptionMapping();

        await app.StartAsync();
        try
        {
            await app.Services.GetRequiredService<BTDBNode>().WaitUntilReadyAsync().WaitAsync(TestNode.Timeout);
            using var client = new HttpClient { BaseAddress = new(url) };

            Assert.Equal("0", await client.GetStringAsync("/api/attr-notes"));
            // Empty text fails Validate with ArgumentException -> mapped to 400 Bad Request by WithBTDBExceptionMapping.
            Assert.Equal(HttpStatusCode.BadRequest, (await client.PostAsync("/api/notes?text=", null)).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await client.PostAsync("/api/notes?text=ok", null)).StatusCode);
            Assert.Equal("1", await client.GetStringAsync("/api/attr-notes"));

            var cluster = await client.GetFromJsonAsync("/api/cluster", BTDBNodeJsonContext.Default.NodeClusterStatusDto);
            Assert.NotNull(cluster);
            Assert.True(cluster.Ready);

            var overview = await client.GetFromJsonAsync("/api/actions/overview", BTDBNodeJsonContext.Default.ActionsOverview);
            Assert.NotNull(overview);
            Assert.NotEqual(Guid.Empty, overview.CoordinatorSession);
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }

    [Fact]
    public async Task PeerPortRestrictsPeerRoutesAndMissingUseBTDBNodeFailsClusterStartup()
    {
        using var root = new TempDirectory();
        var peerUrl = TestNode.FreeLoopbackUrl();
        var peerPort = new Uri(peerUrl).Port;
        var wrongPort = peerPort == 65535 ? peerPort - 1 : peerPort + 1;
        var nodeRoot = Path.Combine(root.Path, "node-1");
        Directory.CreateDirectory(nodeRoot);

        // Missing UseBTDBNode() in a clustered WebApplication fails with a clear message.
        var missingBuilder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = nodeRoot });
        missingBuilder.Logging.ClearProviders();
        missingBuilder.WebHost.UseUrls(peerUrl);
        missingBuilder.AddBTDBNode(TestDomain.Options(cluster: new()
        {
            NodeId = "node-1", PeerUrl = peerUrl, PeerKey = "k", SharedDirectory = Path.Combine(root.Path, "shared-missing")
        }));
        await using (var missingApp = missingBuilder.Build())
        {
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => missingApp.StartAsync());
            Assert.Contains("UseBTDBNode", error.Message);
        }

        // PeerPort rejecting requests arriving on another port.
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = nodeRoot });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(peerUrl);
        builder.AddBTDBNode(TestDomain.Options(cluster: new()
        {
            NodeId = "node-1", PeerUrl = peerUrl, PeerKey = "test-peer-key", SharedDirectory = Path.Combine(root.Path, "shared-port")
        }) with { PeerPort = wrongPort });
        var app = builder.Build();
        app.UseBTDBNode("/internal");
        app.MapGet("/internal/ping", () => "peer-pong");
        await app.StartAsync();
        try
        {
            var peerHttp = app.Services.GetRequiredService<BTDBPeerHttp>();
            Assert.Equal(HttpStatusCode.NotFound,
                (await peerHttp.Client.GetAsync(BTDBPeerHttp.BuildUri(peerUrl, "/internal/ping"))).StatusCode);
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }

    [Fact]
    public async Task ExplicitUseRoutingAfterUseBTDBNodeKeepsMappedHealthAndStorageReachableAndUseBTDBQueryWorks()
    {
        using var root = new TempDirectory();
        var shared = Path.Combine(root.Path, "shared");
        using var holder = new FileSystemLeaderStorage(Path.Combine(shared, "leader"), TimeSpan.FromMinutes(1),
            NodeStorage.InitialLeaderJson("test"), flushToDisk: false);
        Assert.NotNull(await holder.AcquireAsync(CancellationToken.None));

        var peerUrl = TestNode.FreeLoopbackUrl();
        var nodeRoot = Path.Combine(root.Path, "node-1");
        Directory.CreateDirectory(nodeRoot);
        var builder = WebApplication.CreateSlimBuilder(new WebApplicationOptions { ContentRootPath = nodeRoot });
        builder.Logging.ClearProviders();
        builder.WebHost.UseUrls(peerUrl);
        builder.AddBTDBNode(TestDomain.Options(cluster: new()
        {
            NodeId = "node-1", PeerUrl = peerUrl, PeerKey = "k", SharedDirectory = shared
        }));
        var app = builder.Build();
        app.UseBTDBNode();
        app.UseRouting();
        app.UseBTDBQuery();
        app.MapBTDBHealthChecks();
        app.MapBTDBStorageEndpoints("/api/storage");
        app.MapBTDBClusterStatusEndpoint("/api/cluster");
        app.MapGet("/api/notes", [BTDBQuery] () => Ambient.Relation<INoteTable>().Count);

        await app.StartAsync();
        try
        {
            using var client = new HttpClient { BaseAddress = new(peerUrl) };
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/live")).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/api/storage")).StatusCode);
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/api/cluster")).StatusCode);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/notes")).StatusCode);
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }
}
