using System.Diagnostics;
using System.Net;
using BTDB.Replication.Azure.Test;
using BTDB.Replication.EventLog;
using BTDB.Replication.EventSourcing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Extensions.DependencyInjection;

namespace BTDB.Replication.Node.Test;

/// <summary>Nodes of one cluster, each on its own loopback port, over a directory they share or an Azure container.</summary>
public class ClusterTest(BlobStorageFixture azure) : IClassFixture<BlobStorageFixture>
{
    static NodeClusterOptions Node(string nodeId) => new()
    {
        NodeId = nodeId, PeerUrl = TestNode.FreeLoopbackUrl(), PeerKey = "test-peer-key", SharedDirectory = "../shared"
    };

    [Fact]
    public async Task EveryNodeConsumesEveryEventAndSharesTheKeyRing()
    {
        using var root = new TempDirectory();
        await using var first = await TestNode.StartAsync(Path.Combine(root.Path, "node-1"), TestDomain.Options(cluster: Node("node-1")));
        await first.ReadyAsync();
        Assert.True(first.Node.IsCluster);
        Assert.Equal(first.Address!.ToString().TrimEnd('/'), first.Node.PeerUrl);
        Assert.Equal(first.Node.PeerUrl, first.Node.Endpoint);
        await using var second = await TestNode.StartAsync(Path.Combine(root.Path, "node-2"), TestDomain.Options(cluster: Node("node-2")));
        await second.ReadyAsync();
        Assert.Contains(ReplicationNodeRole.Follower, new[] { first.Node.Role, second.Node.Role });

        var id = await first.AddNoteAsync("from the first node");
        Assert.Equal("from the first node", await TestNode.EventuallyAsync(() => second.FindNoteAsync(id), "the note on the second node"));
        var other = await second.AddNoteAsync("from the second node");
        Assert.Equal("from the second node", await TestNode.EventuallyAsync(() => first.FindNoteAsync(other), "the note on the first node"));

        var protectedText = first.Services.GetRequiredService<IDataProtectionProvider>().CreateProtector("test").Protect("secret");
        Assert.Equal("secret", second.Services.GetRequiredService<IDataProtectionProvider>().CreateProtector("test").Unprotect(protectedText));
        Assert.True(Directory.Exists(Path.Combine(root.Path, "shared", "keys")));

        // Live peer discovery resolves node IDs to their peer URLs across nodes and integrates with BTDBPeerHttp.
        var peers = await TestNode.EventuallyAsync(() => Task.FromResult(
            first.Node.GetLivePeers().Count == 2 && second.Node.GetLivePeers().Count == 2 ? first.Node.GetLivePeers() : null),
            "both nodes visible in live peer discovery");
        Assert.Equal(first.Node.PeerUrl, peers["node-1"]);
        Assert.Equal(second.Node.PeerUrl, peers["node-2"]);
        Assert.True(first.Node.TryGetPeerUrl("node-2", out var secondUrl));
        Assert.Equal(second.Node.PeerUrl, secondUrl);
        Assert.NotNull(first.Node.LeaderPeerUrl);
        Assert.Equal(peers, first.Node.GetClusterStatus().LivePeerUrls);
        var firstPeerHttp = first.Services.GetRequiredService<BTDBPeerHttp>();
        Assert.True(firstPeerHttp.TryBuildPeerUri("node-2", "/internal/ping", out var peerUri));
        Assert.Equal(BTDBPeerHttp.BuildUri(second.Node.PeerUrl!, "/internal/ping"), peerUri);
        Assert.Equal(peerUri, firstPeerHttp.BuildPeerUri("node-2", "/internal/ping"));
        Assert.False(firstPeerHttp.TryBuildPeerUri("missing-node", "/internal/ping", out _));
    }

    /// <summary>Nodes of a new generation that restored before its schema was published wait for it. The one that gets
    /// the lease publishes it; the other must ask for a restart, which restores it.</summary>
    [Fact]
    public async Task NodesUpgradedTogetherAllBecomeReady()
    {
        using var root = new TempDirectory();
        // The leader publishes its schema only once both nodes restored a history without it.
        using var restored = new ManualResetEventSlim();
        BTDBNodeOptions Build(ulong generation, NodeClusterOptions node) => TestDomain.Options(cluster: node) with
        {
            ApplicationGeneration = generation,
            RelationNamespaces = generation == 1
                ? ["BTDB.Replication.Node.Test"]
                : ["BTDB.Replication.Node.Test", "BTDB.Replication.Node.TestExtra"],
            Upgrade = (_, _) => Assert.True(restored.Wait(TestNode.Timeout))
        };
        var nodes = new[] { Node("node-1"), Node("node-2") };
        Task<TestNode> Upgraded(int i) => TestNode.StartAsync(Path.Combine(root.Path, $"upgraded-{i}"), Build(2, nodes[i]));
        ulong id;
        await using (var old = await TestNode.StartAsync(Path.Combine(root.Path, "old"), Build(1, nodes[0])))
            id = await old.AddNoteAsync("from the old build");

        var upgraded = new[] { await Upgraded(0), await Upgraded(1) };
        try
        {
            await TestNode.EventuallyAsync(() => Task.FromResult(
                upgraded.All(node => node.Node.Role != ReplicationNodeRole.Restoring) ? upgraded : null), "both nodes to restore");
            Assert.All(upgraded, node => Assert.False(node.Node.IsReady));
            restored.Set();
            var restarts = 0;
            await TestNode.EventuallyAsync(async () =>
            {
                for (var i = 0; i < upgraded.Length; i++)
                {
                    if (!upgraded[i].RestartRequested) continue;
                    restarts++;
                    await upgraded[i].DisposeAsync();
                    upgraded[i] = await Upgraded(i);
                }
                return upgraded.All(node => node.Node.IsReady) ? upgraded : null;
            }, "both upgraded nodes to be ready");
            Assert.Equal(1, restarts);
            foreach (var node in upgraded) Assert.Equal("from the old build", await node.FindNoteAsync(id));
            var next = await upgraded[0].AddNoteAsync("from the new build");
            Assert.Equal("from the new build", await TestNode.EventuallyAsync(() => upgraded[1].FindNoteAsync(next), "the note on the other node"));
        }
        finally
        {
            await Task.WhenAll(upgraded.Select(node => node.DisposeAsync().AsTask()));
        }
    }

    /// <summary>A newer build of the same generation publishes an event or action type the older one lacks. Nothing
    /// detaches the older node, here even the leader, but it will never apply that event, so it must not serve requests.
    /// The newer one goes on and takes over once the older one stops.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnOlderNodeAnswers503AtOnceAtAnEventItCannotRead(bool action)
    {
        using var root = new TempDirectory();
        static void Map(WebApplication app)
        {
            app.MapBTDBHealthChecks();
            app.MapGet("/api/notes", () => Ambient.Relation<INoteTable>().Count).WithBTDBQuery();
            app.MapGet("/api/plain", () => "served");
        }
        await using var older = await TestNode.StartAsync(Path.Combine(root.Path, "node-1"),
            TestDomain.Options(cluster: Node("node-1")) with { TypeNameMapper = new OlderBuildMapper() }, configureApp: Map);
        await older.ReadyAsync();
        await using var newer = await TestNode.StartAsync(Path.Combine(root.Path, "node-2"),
            TestDomain.Options(cluster: Node("node-2")), configureApp: Map);
        await newer.ReadyAsync();
        var id = await newer.AddNoteAsync("both builds know this");
        Assert.NotNull(await TestNode.EventuallyAsync(() => older.FindNoteAsync(id), "the note on the older node"));
        Assert.Equal(ReplicationNodeRole.Leader, older.Node.Role);
        using var client = new HttpClient { BaseAddress = older.Address };
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/api/notes")).StatusCode);

        if (action)
            using (await newer.Node.StartQueryAsync())
                await newer.Services.GetRequiredService<BackendActions.BackendActions>().EnqueueAsync(new PingAction { Message = "new" });
        else await newer.Node.PublishAsync(new NoteRemoved { Id = id });
        var started = Stopwatch.GetTimestamp();
        await TestNode.EventuallyAsync(() => Task.FromResult(older.Node.IsReady ? null : older), "the older node not to be ready");
        // Far below the drain timeout of 30 s, after which the process restarts.
        Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(5));
        Assert.False(older.RestartRequested);
        foreach (var path in new[] { "/api/notes", "/api/plain", "/health/ready" })
            Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync(path)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/health/live")).StatusCode);
        Assert.False(older.Node.TryStartQuery(out _));
        await Assert.ThrowsAsync<InvalidOperationException>(() => older.Node.WaitUntilReadyAsync().WaitAsync(TestNode.Timeout));

        // The newer node goes on.
        using var other = new HttpClient { BaseAddress = newer.Address };
        Assert.Equal(action ? "1" : "0", await other.GetStringAsync("/api/notes"));
        Assert.NotEqual(0ul, await newer.AddNoteAsync("after the older node stopped consuming"));
        await Task.Delay(1000); // many comparisons with the leader's history
        Assert.False(newer.RestartRequested);
        Assert.True(newer.Node.IsReady);
        await older.Host.StopAsync();
        await TestNode.EventuallyAsync(() => Task.FromResult(newer.Node.Role == ReplicationNodeRole.Leader ? newer : null),
            "the newer node to lead");
        Assert.False(newer.RestartRequested);
        if (action)
            Assert.Equal("new", await newer.Services.GetRequiredService<PingActionHandler>().Ran.Task.WaitAsync(TestNode.Timeout));
    }

    /// <summary>An older node that starts after an action of a type it lacks was enqueued restores past that event, so it
    /// serves until the next event of the action.</summary>
    [Fact]
    public async Task ARestartedOlderNodeAnswers503AtAnEventOfAnActionTypeItDoesNotRegister()
    {
        using var root = new TempDirectory();
        await using var newer = await TestNode.StartAsync(Path.Combine(root.Path, "node-1"),
            TestDomain.Options(cluster: Node("node-1")));
        await newer.ReadyAsync();
        var actions = newer.Services.GetRequiredService<BackendActions.BackendActions>();
        string[] ping = [typeof(PingAction).FullName!];
        using (await newer.Node.StartQueryAsync())
        {
            await actions.SuspendAsync(ping);
            await actions.EnqueueAsync(new PingAction { Message = "new" });
        }
        await using var older = await TestNode.StartAsync(Path.Combine(root.Path, "node-2"),
            TestDomain.Options(cluster: Node("node-2")) with
            {
                TypeNameMapper = new OlderBuildMapper(), HandlerFilter = type => type != typeof(PingActionHandler)
            }, configureApp: app => app.MapGet("/api/plain", () => "served"));
        await older.ReadyAsync();
        using var client = new HttpClient { BaseAddress = older.Address };
        Assert.Equal(HttpStatusCode.OK, (await client.GetAsync("/api/plain")).StatusCode);

        using (await newer.Node.StartQueryAsync()) await actions.SuspendAsync(ping, suspended: false);
        await TestNode.EventuallyAsync(() => Task.FromResult(older.Node.IsReady ? null : older), "the older node not to be ready");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, (await client.GetAsync("/api/plain")).StatusCode);
        Assert.Equal("new", await newer.Services.GetRequiredService<PingActionHandler>().Ran.Task.WaitAsync(TestNode.Timeout));
        await Task.Delay(1000); // many comparisons with the leader's history
        Assert.False(older.RestartRequested); // it drains: its history did not diverge
        Assert.True(newer.Node.IsReady);
        Assert.False(newer.RestartRequested);
    }

    /// <summary>A running peer keeps a subscription to the stopping node's event log and a backend action exchange open.
    /// They must not hold the host, up to its shutdown timeout, nor keep the peer from taking the event log over: the
    /// open subscription's heartbeats made the owner look reachable while it accepted no connection any more.</summary>
    [Fact]
    public async Task LeaderStopsAtOnceWhileItsPeerRunsOn()
    {
        using var root = new TempDirectory();
        // An exchange that the stop did not end would be held longer than the stop may take.
        BTDBNodeOptions Build(string nodeId) => TestDomain.Options(cluster: Node(nodeId)) with
        {
            ConfigureActions = actions => actions.PollTimeout = TimeSpan.FromSeconds(8)
        };
        await using var leader = await TestNode.StartAsync(Path.Combine(root.Path, "node-1"), Build("node-1"));
        await leader.ReadyAsync();
        await using var peer = await TestNode.StartAsync(Path.Combine(root.Path, "node-2"), Build("node-2"));
        await peer.ReadyAsync();
        var id = await leader.AddNoteAsync("before");
        Assert.Equal("before", await TestNode.EventuallyAsync(() => peer.FindNoteAsync(id), "the note on the peer"));
        Assert.Equal(ReplicationNodeRole.Leader, leader.Node.Role);
        Assert.True(leader.Services.GetRequiredService<EventLogService>().IsOwner(BTDBNode.DataTopic));
        await TestNode.EventuallyAsync(async () => await leader.Node.GetActionsOverviewAsync() is { Workers.Count: 2 } overview
            ? overview : null, "the peer's worker at the leader");

        var started = Stopwatch.GetTimestamp();
        // Some of these reach the stopping node, the others go to its successor.
        var publishing = Task.WhenAll(Enumerable.Range(0, 20).Select(async i =>
        {
            await Task.Delay(i * 20);
            return await peer.AddNoteAsync($"while stopping {i}");
        }));
        // Not read after the stop, which also waits out the leader's confirmation grants.
        var publishedAt = publishing.ContinueWith(_ => Stopwatch.GetElapsedTime(started),
            TaskContinuationOptions.ExecuteSynchronously);
        await leader.Host.StopAsync();
        var stopped = Stopwatch.GetElapsedTime(started);
        var ids = await publishing.WaitAsync(TestNode.Timeout);
        var published = await publishedAt;

        var times = $"The stop took {stopped}, the peer's events {published}.";
        Assert.True(stopped < TimeSpan.FromSeconds(5), times);
        Assert.True(published < TimeSpan.FromSeconds(2.5), times); // without waiting for the owner timeout of 3 s
        Assert.Equal(20, ids.Distinct().Count());
        for (var i = 0; i < ids.Length; i++) Assert.Equal($"while stopping {i}", await peer.FindNoteAsync(ids[i]));
    }

    [Fact]
    public async Task PeerRoutesAreServedOnlyToRequestsThatDidNotComeThroughAProxy()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(Path.Combine(root.Path, "node-1"), TestDomain.Options(cluster: Node("node-1")));
        await node.ReadyAsync();
        using var client = new HttpClient { BaseAddress = node.Address };
        foreach (var path in new[] { "/_btdb/replication", "/_btdb/eventlog/v1/bounds" })
        {
            Assert.NotEqual(HttpStatusCode.NotFound, (await client.PostAsync(path, null)).StatusCode);
            using var proxied = new HttpRequestMessage(HttpMethod.Post, path);
            proxied.Headers.Add("X-Forwarded-For", "203.0.113.9");
            Assert.Equal(HttpStatusCode.NotFound, (await client.SendAsync(proxied)).StatusCode);
            using var forwarded = new HttpRequestMessage(HttpMethod.Post, path);
            forwarded.Headers.Add("Forwarded", "for=203.0.113.9");
            Assert.Equal(HttpStatusCode.NotFound, (await client.SendAsync(forwarded)).StatusCode);
        }
    }

    /// <summary>On Azure the report names the container by its address, never by the connection string's key.</summary>
    [Fact]
    public async Task OnAzureEverythingLivesInOneContainer()
    {
        using var root = new TempDirectory();
        var container = (await azure.ContainerAsync()).Name;
        var cluster = Node("node-1");
        cluster.SharedDirectory = null;
        cluster.Azure = azure.ConnectionString is { } connectionString
            ? new() { ConnectionString = connectionString, Container = container }
            : new() { ServiceUri = azure.Endpoint.ToString(), Container = container };
        var options = TestDomain.Options(cluster: cluster);
        if (azure.LiveCredential is { } credential)
            options = options with { AzureCredential = credential };
        await using var node = await TestNode.StartAsync(Path.Combine(root.Path, "node-1"), options);
        var id = await node.AddNoteAsync("in the container");
        Assert.Equal("in the container", await node.FindNoteAsync(id));

        var reports = node.Services.GetRequiredService<NodeStorageReport>();
        var report = await TestNode.EventuallyAsync(async () =>
        {
            var current = await reports.ReadAsync(CancellationToken.None);
            return current.Database.Files.Any(file => file.Type == "trl" && file.Length > 0) &&
                   current.EventLog.Objects.Any(one => one.Topic == BTDBNode.DataTopic) ? current : null;
        }, "the published TRL and the data topic's objects");
        Assert.Equal(NodeStorage.AzureBlobStorageKind, report.Kind);
        Assert.EndsWith("/" + container, report.Location);
        Assert.DoesNotContain("AccountKey", report.Location, StringComparison.OrdinalIgnoreCase);
        Assert.Equal("node-1", report.Node);
        Assert.Null(report.Database.Error);
        Assert.Null(report.EventLog.Error);
        Assert.True(report.EventLog.MetadataLength > 0);

        var versions = await reports.ReadVersionsAsync(CancellationToken.None);
        Assert.True(versions.Supported);
        Assert.Null(versions.Error);
        Assert.Contains(versions.Groups, group => group.Prefix == "db/main/*.trl" && group.Current >= 1);
        Assert.Contains(versions.Groups, group => group.Prefix == "eventlog/data/" && group.Current > 0);
        Assert.Contains(versions.Groups, group => group.Prefix == "cluster/" && group.Current == 1);

        Assert.NotNull(node.Services.GetRequiredService<NodeStorage>().Container);
        node.Services.GetRequiredService<IDataProtectionProvider>().CreateProtector("test").Protect("secret");
        Assert.True(await node.Services.GetRequiredService<NodeStorage>().Container!.GetBlobClient("dataprotection/keys.xml").ExistsAsync());

        // INodeBlobStore uses the same container under blobs/{sha256[..2]}/{sha256}.
        var blobs = node.Services.GetRequiredService<INodeBlobStore>();
        var payload = "azure content-addressed payload"u8.ToArray();
        var (sha256, size) = await blobs.PutAsync(new MemoryStream(payload), 1024);
        Assert.Equal(payload.Length, size);
        Assert.True(await blobs.ExistsAsync(sha256));
        Assert.True(await node.Services.GetRequiredService<NodeStorage>().Container!
            .GetBlobClient($"{NodeStorage.BlobsPrefix}{sha256[..2]}/{sha256}").ExistsAsync());
        await using (var stream = await blobs.OpenReadAsync(sha256))
        {
            Assert.NotNull(stream);
            using var copy = new MemoryStream();
            await stream.CopyToAsync(copy);
            Assert.Equal(payload, copy.ToArray());
        }
        // Idempotent re-upload of the same content succeeds cleanly.
        var (secondSha, _) = await blobs.PutAsync(new MemoryStream(payload), 1024);
        Assert.Equal(sha256, secondSha);
        Assert.Equal(payload.Length, await blobs.GetLengthAsync(sha256));

        // In-memory upload and delete also work on Azure.
        var memPayload = "azure in-memory payload"u8.ToArray();
        var (memSha, memSize) = await blobs.PutAsync(memPayload);
        Assert.Equal(memPayload.Length, memSize);
        Assert.Equal(memPayload.Length, await blobs.GetLengthAsync(memSha));
        Assert.True(await blobs.DeleteAsync(memSha));
        Assert.False(await blobs.ExistsAsync(memSha));

        var reportWithBlobs = await reports.ReadAsync(CancellationToken.None);
        Assert.NotNull(reportWithBlobs.Blobs);
        Assert.Null(reportWithBlobs.Blobs.Error);
        Assert.Equal(1, reportWithBlobs.Blobs.Count);
        Assert.Equal(payload.Length, reportWithBlobs.Blobs.TotalLength);
        Assert.NotNull(reportWithBlobs.Leader);
        Assert.Null(reportWithBlobs.Leader.Error);
        Assert.Equal("node-1", reportWithBlobs.Leader.NodeId);
    }
}
