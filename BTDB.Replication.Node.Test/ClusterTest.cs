using System.Net;
using BTDB.Replication.Azure.Test;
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
            options = new()
            {
                ClusterId = options.ClusterId, ApplicationGeneration = options.ApplicationGeneration, Relations = options.Relations,
                Handlers = options.Handlers, Cluster = cluster, FlushToDisk = false, AzureCredential = credential
            };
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
    }
}
