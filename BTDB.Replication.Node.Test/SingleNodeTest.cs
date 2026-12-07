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
            await actions.EnqueueAsync(new Shout { Text = "hello" });
        var outcome = await node.Shouts.Finished.Task.WaitAsync(TestNode.Timeout);
        Assert.Equal(ActionOutcomeKind.Completed, outcome.Kind);
        Assert.Equal("HELLO", outcome.Result?.Text);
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
}
