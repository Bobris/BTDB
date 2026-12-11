using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using BTDB.Replication.EventSourcing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Hosting;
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
        app.MapHealthChecks("/health/manual-live", new HealthCheckOptions { Predicate = _ => false });
        app.MapGet("/api/ping", () => "pong");
        app.MapGet("/api/notes", () => Ambient.Relation<INoteTable>().Count).WithBTDBQuery();
        app.MapGet("/api/query-allowed", () => Ambient.Relation<INoteTable>().Count).WithBTDBQuery().AllowWhenNotReady();
        app.MapGet("/api/status", (BTDBNode node) => node.IsReady ? "ready" : "not-ready").AllowWhenNotReady();
        app.MapGet("/internal/ping", () => "peer-pong");

        await app.StartAsync();
        try
        {
            using var client = new HttpClient { BaseAddress = new(peerUrl) };
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/ping")).StatusCode);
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
        app.MapGet("/api/ping", () => "pong");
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

            var post = await client.PostAsync("/api/notes?text=hello", null);
            Assert.Equal(HttpStatusCode.OK, post.StatusCode);
            var id = await post.Content.ReadFromJsonAsync<ulong>();
            Assert.Equal("hello", await client.GetStringAsync($"/api/notes/{id}"));
        }
        finally
        {
            await app.StopAsync();
            await app.DisposeAsync();
        }
    }
}
