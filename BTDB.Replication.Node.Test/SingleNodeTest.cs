using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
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
        Assert.True(node.Node.IsReady);
        var health = node.Services.GetRequiredService<HealthCheckService>();
        var report = await health.CheckHealthAsync(check => check.Tags.Contains("ready"));
        Assert.Equal(HealthStatus.Healthy, report.Status);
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

    [Fact]
    public async Task StartQueryAsyncWaitUntilReadyAndIEventPublisherWorkBeforeAndAfterStartup()
    {
        using var root = new TempDirectory();
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder(new Microsoft.Extensions.Hosting.HostApplicationBuilderSettings
        {
            ContentRootPath = root.Path, DisableDefaults = true
        });
        builder.AddBTDBNode(TestDomain.Options());
        using var host = builder.Build();
        var node = host.Services.GetRequiredService<BTDBNode>();
        var publisher = host.Services.GetRequiredService<IEventPublisher>();
        Assert.Same(node, publisher);

        // Slow path: call StartQueryAsync BEFORE the host starts, verifying AsyncLocal flows back to the caller.
        var slowPathTask = Task.Run(async () =>
        {
            using (await node.StartQueryAsync().ConfigureAwait(false))
            {
                Assert.True(Ambient.IsQuery);
                return (await Ambient.PublishAndWaitEventAsync(new NoteAdded { Text = "slow-path" })).Id;
            }
        });
        var slowPublishTask = publisher.PublishAndWaitAsync(new NoteAdded { Text = "via-interface" });
        var waitAppliedBeforeStartup = publisher.WaitForAppliedAsync(1);

        await host.StartAsync();
        try
        {
            var slowId = await slowPathTask.WaitAsync(TestNode.Timeout);
            var interfaceResult = await slowPublishTask.WaitAsync(TestNode.Timeout);
            await waitAppliedBeforeStartup.WaitAsync(TestNode.Timeout);
            Assert.True(node.IsReady);
            Assert.Same(node.Publisher, await node.WaitUntilReadyAsync());
            await node.WaitForAppliedAsync(node.Publisher!.LastAppliedEventId);

            // Fast path: StartQueryAsync completes synchronously once Ready completed.
            var fastAwaitable = node.StartQueryAsync();
            Assert.True(fastAwaitable.GetAwaiter().IsCompleted);
            using (await fastAwaitable)
            {
                Assert.Equal("slow-path", Ambient.Relation<INoteTable>().FindByIdOrDefault(slowId)?.Text);
                Assert.Equal("via-interface", Ambient.Relation<INoteTable>().FindByIdOrDefault(interfaceResult.Id)?.Text);
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task NodeMetricsReportsLeaderReadyAndAppliedEventsWithNodeTags()
    {
        using var root = new TempDirectory();
        var measurements = new ConcurrentDictionary<(string Instance, string Name), (long Value, string? NodeId)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == BTDBNodeHosting.MeterName)
                meterListener.EnableMeasurementEvents(instrument);
        };
        void Record(Instrument instrument, long value)
        {
            string? instance = null, nodeId = null;
            if (instrument.Meter.Tags != null)
                foreach (var tag in instrument.Meter.Tags)
                {
                    if (tag.Key == "btdb.node.instance") instance = tag.Value?.ToString();
                    else if (tag.Key == "btdb.node.id") nodeId = tag.Value?.ToString();
                }
            if (instance != null)
                measurements[(instance, instrument.Name)] = (value, nodeId);
        }
        listener.SetMeasurementEventCallback<int>((instrument, value, _, _) => Record(instrument, value));
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => Record(instrument, value));
        listener.Start();

        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        await node.AddNoteAsync("measured");
        var instance = node.Services.GetRequiredService<NodeMetrics>().InstanceId;
        listener.RecordObservableInstruments();

        Assert.Equal((1L, BTDBNodeHosting.SingleNode), measurements[(instance, "btdb.node.leader")]);
        Assert.Equal((1L, BTDBNodeHosting.SingleNode), measurements[(instance, "btdb.node.ready")]);
        var applied = measurements[(instance, "btdb.node.events.applied")];
        Assert.True(applied.Value >= 1);
        Assert.Equal(BTDBNodeHosting.SingleNode, applied.NodeId);
        Assert.True(measurements[(instance, "btdb.node.restore.attempts")].Value >= 1);
        Assert.Equal(0L, measurements[(instance, "btdb.node.restore.failures")].Value);
        Assert.True(measurements[(instance, "btdb.node.leader.sessions")].Value >= 1);
        Assert.Equal(0L, measurements[(instance, "btdb.node.leader.lost_sessions")].Value);
        Assert.Equal(0L, measurements[(instance, "btdb.node.replication.failed_steps")].Value);
    }

    [Fact]
    public async Task NoResultActionHandlerRunsWithoutManualRegistration()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        var actions = node.Services.GetRequiredService<BackendActions.BackendActions>();
        using (await node.Node.StartQueryAsync())
            await actions.EnqueueAsync(new PingAction { Message = "pong" });
        Assert.Equal("pong", await node.Services.GetRequiredService<PingActionHandler>().Ran.Task.WaitAsync(TestNode.Timeout));
    }

    [Fact]
    public async Task InitializersRunInOrderAndGateReadiness()
    {
        using var root = new TempDirectory();
        var order = new List<string>();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder(new Microsoft.Extensions.Hosting.HostApplicationBuilderSettings
        {
            ContentRootPath = root.Path, DisableDefaults = true
        });
        builder.AddBTDBNode(TestDomain.Options());
        builder.Services.AddBTDBNodeInitializer(async (node, publisher, cancellation) =>
        {
            order.Add("first");
            Assert.False(node.IsReady);
            entered.TrySetResult();
            await release.Task.WaitAsync(cancellation);
            await publisher.PublishAndWaitAsync(new NoteAdded { Text = "seeded" }, cancellation);
        });
        builder.Services.AddBTDBNodeInitializer((node, _, _) =>
        {
            order.Add("second");
            Assert.False(node.IsReady);
            return Task.CompletedTask;
        });
        using var host = builder.Build();
        var node = host.Services.GetRequiredService<BTDBNode>();
        await host.StartAsync();
        try
        {
            await entered.Task.WaitAsync(TestNode.Timeout);
            Assert.False(node.IsReady);
            Assert.False(node.Ready.IsCompleted);

            release.SetResult();
            await node.WaitUntilReadyAsync().WaitAsync(TestNode.Timeout);
            Assert.True(node.IsReady);
            Assert.Equal(["first", "second"], order);
            using (await node.StartQueryAsync())
                Assert.Contains(Ambient.Relation<INoteTable>(), n => n.Text == "seeded");
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task RunWhileLeaderAsyncRunsAfterReadyAndStopsCleanlyWithNode()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        var seeded = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();
        var leaderTask = node.Node.RunWhileLeaderAsync(async (publisher, leader) =>
        {
            var result = await publisher.PublishAndWaitAsync(new NoteAdded { Text = "from-leader" }, leader);
            seeded.TrySetResult(result.Id);
            try { await Task.Delay(Timeout.Infinite, leader); }
            catch (OperationCanceledException) { cancelled.TrySetResult(); throw; }
        }, stop.Token);

        var id = await seeded.Task.WaitAsync(TestNode.Timeout);
        Assert.Equal("from-leader", await node.FindNoteAsync(id));
        await stop.CancelAsync();
        await cancelled.Task.WaitAsync(TestNode.Timeout);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => leaderTask.WaitAsync(TestNode.Timeout));
    }
}
