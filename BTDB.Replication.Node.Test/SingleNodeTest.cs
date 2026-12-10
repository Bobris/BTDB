using BTDB.BackendActions;
using BTDB.Replication.EventSourcing;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace BTDB.Replication.Node.Test;

/// <summary>A single node keeps everything below its data directory and needs no HTTP server.</summary>
public class SingleNodeTest
{
    [Fact]
    public async Task EventsAreConsumedIntoTheDatabaseAndRestoredAfterARestart()
    {
        using var root = new TempDirectory();
        ulong id;
        await using (var node = await TestNode.StartAsync(root.Path, TestDomain.Options()))
        {
            id = await node.AddNoteAsync("first");
            Assert.Equal("first", await node.FindNoteAsync(id));
            Assert.Equal(BTDBNodeHosting.SingleNode, node.Node.NodeId);
            Assert.Equal(BTDBNodeHosting.SingleNode, node.Node.Endpoint);
            Assert.Null(node.Node.PeerUrl);
            Assert.False(node.Node.IsCluster);
            Assert.Equal(ReplicationNodeRole.Leader, node.Node.Role);
        }
        Assert.True(Directory.Exists(Path.Combine(root.Path, "data", "shared", "db", BTDBNode.Database)));
        Assert.True(Directory.Exists(Path.Combine(root.Path, "data", "cache")));

        await using (var node = await TestNode.StartAsync(root.Path, TestDomain.Options()))
        {
            Assert.Equal("first", await node.FindNoteAsync(id));
            Assert.True(await node.AddNoteAsync("second") > id);
        }
    }

    [Fact]
    public async Task TheNodeIsReadyOnlyOnceItsApplicationRuns()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        await node.ReadyAsync();
        var health = node.Services.GetRequiredService<HealthCheckService>();
        var report = await TestNode.EventuallyAsync(async () =>
        {
            var current = await health.CheckHealthAsync(check => check.Tags.Contains("ready"));
            return current.Status == HealthStatus.Healthy ? current : null;
        }, "a healthy node");
        Assert.Contains("btdb-node", report.Entries.Keys);
    }

    [Fact]
    public async Task BackendActionsRunWithoutAnyRegistrationOfTheApplication()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        var publisher = await node.ReadyAsync();
        var actions = node.Services.GetRequiredService<BackendActions.BackendActions>();
        using (publisher.StartQuery())
            await actions.EnqueueAsync(new Shout { Text = "hello", Again = 1 });
        var outcome = await node.Shouts.Finished.Task.WaitAsync(TestNode.Timeout);
        Assert.Equal(ActionOutcomeKind.Completed, outcome.Kind);
        Assert.Equal("HELLO", outcome.Result?.Text);
        Assert.Equal(2, node.Shouts.Shouts); // the follow-up its handler enqueued with the node's BackendActions
    }

    [Fact]
    public async Task ConsumeOnlyActionsRunWithoutManualRegistration()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        var id = await node.AddNoteAsync("temporary");
        Assert.Equal("temporary", await node.FindNoteAsync(id));
        var publisher = await node.ReadyAsync();
        var actions = node.Services.GetRequiredService<BackendActions.BackendActions>();
        using (publisher.StartQuery())
            await actions.EnqueueAsync(new RemoveNote { NoteId = id });
        Assert.Null(await node.FindNoteAsync(id));
    }

    [Fact]
    public async Task TheKeyRingIsKeptInTheDataDirectory()
    {
        using var root = new TempDirectory();
        string protectedText;
        await using (var node = await TestNode.StartAsync(root.Path, TestDomain.Options()))
            protectedText = node.Services.GetRequiredService<IDataProtectionProvider>().CreateProtector("test").Protect("secret");
        Assert.NotEmpty(Directory.GetFiles(Path.Combine(root.Path, "data", "keys")));
        await using (var node = await TestNode.StartAsync(root.Path, TestDomain.Options()))
            Assert.Equal("secret", node.Services.GetRequiredService<IDataProtectionProvider>().CreateProtector("test").Unprotect(protectedText));
    }

    [Fact]
    public async Task AnInvalidEventIsRefusedBeforeItIsPublished()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        var publisher = await node.ReadyAsync();
        using (publisher.StartQuery())
            await Assert.ThrowsAsync<ArgumentException>(() => Ambient.PublishAndWaitEventAsync(new NoteAdded()));
    }

    [Fact]
    public async Task RelationsCanBeDiscoveredAutomaticallyWithoutExplicitList()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, new()
        {
            ClusterId = "test", ApplicationGeneration = TestDomain.Generation, FlushToDisk = false
        });
        var id = await node.AddNoteAsync("auto");
        Assert.Equal("auto", await node.FindNoteAsync(id));
    }

    [Fact]
    public async Task LateLoadedHandlersNotRegisteredInContainerStillResolveWithGeneratedFactories()
    {
        using var root = new TempDirectory();
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder(new Microsoft.Extensions.Hosting.HostApplicationBuilderSettings
        {
            ContentRootPath = root.Path, DisableDefaults = true
        });
        builder.AddBTDBNode(TestDomain.Options());
        // Simulate handlers whose assembly loaded after AddBTDBNode, so TryAddSingleton never saw them.
        for (var i = builder.Services.Count - 1; i >= 0; i--)
            if (builder.Services[i].ServiceType == typeof(NoteAddedHandler) ||
                builder.Services[i].ServiceType == typeof(RemoveNoteHandler))
                builder.Services.RemoveAt(i);
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var node = host.Services.GetRequiredService<BTDBNode>();
            var publisher = await node.Ready.WaitAsync(TestNode.Timeout);
            var actions = host.Services.GetRequiredService<BackendActions.BackendActions>();
            ulong id;
            using (publisher.StartQuery())
            {
                id = (await Ambient.PublishAndWaitEventAsync(new NoteAdded { Text = "late" })).Id;
                Assert.Equal("late", Ambient.Relation<INoteTable>().FindByIdOrDefault(id)?.Text);
                await actions.EnqueueAsync(new RemoveNote { NoteId = id });
                Assert.Null(Ambient.Relation<INoteTable>().FindByIdOrDefault(id));
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }
}
