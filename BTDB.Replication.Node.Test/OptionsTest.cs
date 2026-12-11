using BTDB.Replication.EventLog;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace BTDB.Replication.Node.Test;

/// <summary>Configuration mistakes stop the host from being built, not a node later.</summary>
public class OptionsTest
{
    [Theory]
    [InlineData("", "")]
    [InlineData("UseDevelopmentStorage=true", "https://account.blob.core.windows.net")]
    public void AzureStorageNeedsExactlyOneWayToConnect(string connectionString, string serviceUri)
    {
        var options = TestDomain.Options(cluster: new()
        {
            NodeId = "node-1", PeerUrl = "http://127.0.0.1:1", PeerKey = "key",
            Azure = new() { ConnectionString = connectionString, ServiceUri = serviceUri }
        });
        Assert.Throws<InvalidOperationException>(() => NodeStorage.Create(options, Path.GetTempPath()));
    }

    [Fact]
    public void AClusterNeedsSharedStorage()
    {
        var options = TestDomain.Options(cluster: new() { NodeId = "node-1", PeerUrl = "http://127.0.0.1:1", PeerKey = "key" });
        Assert.Throws<InvalidOperationException>(() => NodeStorage.Create(options, Path.GetTempPath()));
    }

    [Theory]
    [InlineData("", "http://127.0.0.1:1", "key")]
    [InlineData("node-1", "", "key")]
    [InlineData("node-1", "http://127.0.0.1:1", "")]
    public void AClusterNodeNeedsItsIdentityAddressAndPeerKey(string nodeId, string peerUrl, string peerKey)
    {
        using var root = new TempDirectory();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { ContentRootPath = root.Path, DisableDefaults = true });
        var options = TestDomain.Options(cluster: new()
        {
            NodeId = nodeId, PeerUrl = peerUrl, PeerKey = peerKey, SharedDirectory = "shared"
        });
        Assert.Throws<InvalidOperationException>(() => builder.AddBTDBNode(options));
    }

    [Fact]
    public void OnlyOneNodeFitsInAHost()
    {
        using var root = new TempDirectory();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { ContentRootPath = root.Path, DisableDefaults = true });
        builder.AddBTDBNode(TestDomain.Options());
        Assert.Throws<InvalidOperationException>(() => builder.AddBTDBNode(TestDomain.Options()));
    }

    [Fact]
    public void TheLeaderDocumentNamesTheClusterAsJson()
    {
        using var document = System.Text.Json.JsonDocument.Parse(NodeStorage.InitialLeaderJson("a\"b"));
        Assert.Equal("a\"b", document.RootElement.GetProperty("clusterId").GetString());
        Assert.Equal(0, document.RootElement.GetProperty("term").GetInt32());
    }

    [Fact]
    public void AddBTDBNodeBindsDeploymentSettingsFromConfiguration()
    {
        using var root = new TempDirectory();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { ContentRootPath = root.Path, DisableDefaults = true });
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["App:DataDirectory"] = "custom-data",
            ["App:FlushToDisk"] = "false",
            ["App:Cluster:NodeId"] = "pod-0",
            ["App:Cluster:PeerUrl"] = "http://127.0.0.1:5999",
            ["App:Cluster:PeerKey"] = "secret-key",
            ["App:Cluster:SharedDirectory"] = "cluster-shared"
        });
        builder.AddBTDBNode(new BTDBNodeOptions
        {
            ClusterId = "test",
            ApplicationGeneration = 1,
            Relations = [typeof(INoteTable)]
        }, builder.Configuration.GetSection("App"), out var info);

        Assert.Equal("test", info.ClusterId);
        Assert.Equal("pod-0", info.NodeId);
        Assert.True(info.IsCluster);
        Assert.Equal("http://127.0.0.1:5999", info.PeerUrl);
        Assert.Equal(Path.Combine(root.Path, "custom-data"), info.DataDirectory);

        using var host = builder.Build();
        var node = host.Services.GetRequiredService<BTDBNode>();
        var storage = host.Services.GetRequiredService<NodeStorage>();
        Assert.Same(info, host.Services.GetRequiredService<BTDBNodeInfo>());
        Assert.Equal("pod-0", node.NodeId);
        Assert.Equal(Path.Combine(root.Path, "cluster-shared"), storage.Directory);

        using var singleRoot = new TempDirectory();
        var singleBuilder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { ContentRootPath = singleRoot.Path, DisableDefaults = true });
        singleBuilder.AddBTDBNode(TestDomain.Options(), null, out var singleInfo);
        Assert.Equal(BTDBNodeHosting.SingleNode, singleInfo.NodeId);
        Assert.False(singleInfo.IsCluster);
        Assert.Null(singleInfo.PeerUrl);
        Assert.Equal(Path.Combine(singleRoot.Path, "data"), singleInfo.DataDirectory);
    }

    [Fact]
    public void RelationsAreDiscoveredAutomaticallyAndCanBeFilteredByNamespaces()
    {
        static Type[] Resolve(BTDBNodeOptions options)
        {
            using var root = new TempDirectory();
            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { ContentRootPath = root.Path, DisableDefaults = true });
            builder.AddBTDBNode(options);
            using var host = builder.Build();
            return host.Services.GetRequiredService<BTDBNode>().ResolveRelations();
        }

        // Neither Relations nor RelationNamespaces: discovers every generated relation plus BackendActions.
        var all = Resolve(new() { ClusterId = "test", ApplicationGeneration = 1, FlushToDisk = false });
        Assert.Contains(typeof(INoteTable), all);
        Assert.Contains(typeof(Sub.ISubNoteTable), all);
        Assert.Contains(typeof(TestExtra.IExtraNoteTable), all);
        Assert.Contains(typeof(OtherDomain.IOtherNoteTable), all);
        foreach (var required in BackendActions.BackendActions.RelationTypes) Assert.Contains(required, all);

        // RelationNamespaces only: matches exact namespace and sub-namespaces, not sibling prefixes.
        var filtered = Resolve(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, RelationNamespaces = ["BTDB.Replication.Node.Test"], FlushToDisk = false
        });
        Assert.Contains(typeof(INoteTable), filtered);
        Assert.Contains(typeof(Sub.ISubNoteTable), filtered);
        Assert.DoesNotContain(typeof(TestExtra.IExtraNoteTable), filtered);
        Assert.DoesNotContain(typeof(OtherDomain.IOtherNoteTable), filtered);
        foreach (var required in BackendActions.BackendActions.RelationTypes) Assert.Contains(required, filtered);

        // Empty RelationNamespaces: discovers no application relations, still includes BackendActions.
        var none = Resolve(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, RelationNamespaces = [], FlushToDisk = false
        });
        Assert.DoesNotContain(typeof(INoteTable), none);
        Assert.Equal(BackendActions.BackendActions.RelationTypes.Count, none.Length);

        // Explicit Relations only: does not auto-discover others.
        var explicitOnly = Resolve(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, Relations = [typeof(INoteTable)], FlushToDisk = false
        });
        Assert.Contains(typeof(INoteTable), explicitOnly);
        Assert.DoesNotContain(typeof(Sub.ISubNoteTable), explicitOnly);
        Assert.DoesNotContain(typeof(OtherDomain.IOtherNoteTable), explicitOnly);

        // Explicit Relations + RelationNamespaces: combines and deduplicates both.
        var combined = Resolve(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, Relations = [typeof(INoteTable)],
            RelationNamespaces = ["BTDB.Replication.Node.OtherDomain"], FlushToDisk = false
        });
        Assert.Contains(typeof(INoteTable), combined);
        Assert.Contains(typeof(OtherDomain.IOtherNoteTable), combined);
        Assert.DoesNotContain(typeof(Sub.ISubNoteTable), combined);
    }

    [Fact]
    public void DataEventLogRetentionDefaultsTo30DaysAndComposesWithEventLogOptions()
    {
        var defaults = BTDBNodeHosting.ResolveEventLogOptions(TestDomain.Options());
        Assert.Equal(new EventLogRetention(MaxAge: TimeSpan.FromDays(30)), defaults.Retention?.Invoke(BTDBNode.DataTopic));
        Assert.Null(defaults.Retention?.Invoke("other"));

        var forever = BTDBNodeHosting.ResolveEventLogOptions(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, DataEventLogRetention = null
        });
        Assert.Null(forever.Retention?.Invoke(BTDBNode.DataTopic));

        var hostsRetention = new EventLogRetention(MaxAge: TimeSpan.FromDays(1));
        var combined = BTDBNodeHosting.ResolveEventLogOptions(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, DataEventLogRetention = TimeSpan.FromDays(14),
            EventLog = new() { Retention = topic => topic == "hosts" ? hostsRetention : null }
        });
        Assert.Equal(hostsRetention, combined.Retention?.Invoke("hosts"));
        Assert.Equal(new EventLogRetention(MaxAge: TimeSpan.FromDays(14)), combined.Retention?.Invoke(BTDBNode.DataTopic));
        Assert.Null(combined.Retention?.Invoke("other"));

        // An explicit policy for "data" in EventLog.Retention overrides DataEventLogRetention.
        var overridden = BTDBNodeHosting.ResolveEventLogOptions(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, DataEventLogRetention = TimeSpan.FromDays(14),
            EventLog = new() { Retention = topic => topic == BTDBNode.DataTopic ? EventLogRetention.Forever : null }
        });
        Assert.Equal(EventLogRetention.Forever, overridden.Retention?.Invoke(BTDBNode.DataTopic));

        Assert.Throws<ArgumentOutOfRangeException>(() => BTDBNodeHosting.ResolveEventLogOptions(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, DataEventLogRetention = TimeSpan.Zero
        }));
        Assert.Throws<ArgumentOutOfRangeException>(() => BTDBNodeHosting.ResolveEventLogOptions(new()
        {
            ClusterId = "test", ApplicationGeneration = 1, DataEventLogRetention = TimeSpan.FromSeconds(-1)
        }));
    }

    [Fact]
    public void DataEventLogRetentionBindsFromConfiguration()
    {
        var customConfig = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["DataEventLogRetention"] = "7.00:00:00" })
            .Build();
        var bound = BTDBNodeHosting.BindConfiguration(TestDomain.Options(), customConfig);
        Assert.Equal(TimeSpan.FromDays(7), bound.DataEventLogRetention);

        var foreverConfig = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["DataEventLogRetention"] = "" })
            .Build();
        var boundForever = BTDBNodeHosting.BindConfiguration(TestDomain.Options(), foreverConfig);
        Assert.Null(boundForever.DataEventLogRetention);
    }

    [Fact]
    public void ActionWorkerCpuAndDomainAssembliesBindAndValidate()
    {
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["ActionWorkerCpu"] = "2500" })
            .Build();
        var options = new BTDBNodeOptions
        {
            ClusterId = "test", ApplicationGeneration = 1, DomainAssemblies = [typeof(OptionsTest).Assembly], FlushToDisk = false
        };
        var bound = BTDBNodeHosting.BindConfiguration(options, config);
        Assert.Equal(2500, bound.ActionWorkerCpu);
        Assert.Equal(options.DomainAssemblies, bound.DomainAssemblies);

        using var root = new TempDirectory();
        var badCpuBuilder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { ContentRootPath = root.Path, DisableDefaults = true });
        Assert.Throws<ArgumentOutOfRangeException>(() => badCpuBuilder.AddBTDBNode(new BTDBNodeOptions
        {
            ClusterId = "test", ApplicationGeneration = 1, ActionWorkerCpu = 0, FlushToDisk = false
        }));

        var nullAssemblyBuilder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings { ContentRootPath = root.Path, DisableDefaults = true });
        Assert.Throws<ArgumentNullException>(() => nullAssemblyBuilder.AddBTDBNode(new BTDBNodeOptions
        {
            ClusterId = "test", ApplicationGeneration = 1, DomainAssemblies = [null!], FlushToDisk = false
        }));
    }

    [Fact]
    public void PeerHttpBuildsUrisAndAuthorizesClusterRequestsOnly()
    {
        Assert.Equal(new Uri("https://pod-0:8443/internal/live?id=1"),
            BTDBPeerHttp.BuildUri("https://pod-0:8443/", "/internal/live?id=1"));
        Assert.Equal(new Uri("http://127.0.0.1:5080/internal/rpc"),
            BTDBPeerHttp.BuildUri("http://127.0.0.1:5080", "internal/rpc"));

        using var single = new BTDBPeerHttp(null);
        var http = new DefaultHttpContext();
        http.Request.Headers.Authorization = "Bearer anything";
        Assert.False(single.IsAuthorized(http));
        Assert.Null(single.Client.DefaultRequestHeaders.Authorization);

        using var cluster = new BTDBPeerHttp("secret-key");
        Assert.Equal("Bearer", cluster.Client.DefaultRequestHeaders.Authorization?.Scheme);
        Assert.Equal("secret-key", cluster.Client.DefaultRequestHeaders.Authorization?.Parameter);
        Assert.False(cluster.IsAuthorized(http));
        http.Request.Headers.Authorization = "Bearer secret-key";
        Assert.True(cluster.IsAuthorized(http));
        http.Request.Headers.Authorization = "Basic secret-key";
        Assert.False(cluster.IsAuthorized(http));
    }
}
