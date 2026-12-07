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
}
