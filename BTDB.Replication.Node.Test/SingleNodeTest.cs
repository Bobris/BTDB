using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using BTDB.BackendActions;
using BTDB.Replication.EventSourcing;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;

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
    public async Task ANodeThatStopsLetsAReadFinish()
    {
        using var root = new TempDirectory();
        var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        var id = await node.AddNoteAsync("read while stopping");
        var publisher = await node.ReadyAsync();
        using var reading = new ManualResetEventSlim();
        using var finish = new ManualResetEventSlim();
        var read = Task.Run(() =>
        {
            using var scope = publisher.StartQuery();
            var notes = Ambient.Relation<INoteTable>();
            reading.Set();
            Assert.True(finish.Wait(TestNode.Timeout));
            return notes.FindByIdOrDefault(id)?.Text;
        });
        Assert.True(reading.Wait(TestNode.Timeout));
        await node.Host.StopAsync();
        var disposing = node.DisposeAsync().AsTask();
        await Task.Delay(100);
        Assert.False(disposing.IsCompleted);
        finish.Set();
        Assert.Equal("read while stopping", await read.WaitAsync(TestNode.Timeout));
        await disposing.WaitAsync(TestNode.Timeout);
        using (publisher.StartQuery())
            Assert.Throws<ObjectDisposedException>(() => Ambient.Relation<INoteTable>());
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
        var measurements = new ConcurrentDictionary<(string Meter, string Instance, string Name), (long Value, string? NodeId, Type InstrumentType)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (BTDBNodeHosting.MeterNames.Contains(instrument.Meter.Name))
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
                measurements[(instrument.Meter.Name, instance, instrument.Name)] = (value, nodeId, instrument.GetType());
        }
        listener.SetMeasurementEventCallback<int>((instrument, value, _, _) => Record(instrument, value));
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => Record(instrument, value));
        listener.SetMeasurementEventCallback<double>((instrument, value, _, _) => Record(instrument, (long)(value * 1000)));
        listener.Start();

        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        await node.AddNoteAsync("measured");
        _ = await node.Node.GetActionsOverviewAsync().WaitAsync(TestNode.Timeout);
        var instance = node.Services.GetRequiredService<NodeMetrics>().InstanceId;
        listener.RecordObservableInstruments();

        Assert.Equal((1L, BTDBNodeHosting.SingleNode), (measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.leader")].Value, measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.leader")].NodeId));
        Assert.Equal((1L, BTDBNodeHosting.SingleNode), (measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.ready")].Value, measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.ready")].NodeId));
        Assert.Equal((long)ReplicationNodeRole.Leader, measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.role")].Value);
        Assert.Equal(1L, measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.live_peers")].Value);
        Assert.True(measurements.ContainsKey((BTDBNodeHosting.MeterName, instance, "btdb.node.restore.duration")));
        var applied = measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.events.applied")];
        Assert.True(applied.Value >= 1);
        Assert.Equal(BTDBNodeHosting.SingleNode, applied.NodeId);
        Assert.Equal(typeof(ObservableGauge<long>), applied.InstrumentType);
        Assert.True(measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.restore.attempts")].Value >= 1);
        Assert.Equal(0L, measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.restore.failures")].Value);
        Assert.True(measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.leader.sessions")].Value >= 1);
        Assert.Equal(0L, measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.leader.lost_sessions")].Value);
        Assert.Equal(0L, measurements[(BTDBNodeHosting.MeterName, instance, "btdb.node.replication.failed_steps")].Value);
        // Backend actions meter shares the same btdb.node.instance and btdb.node.id tags via IMeterFactory.
        Assert.True(measurements.ContainsKey((BackendActionsHost.MeterName, instance, "btdb.backend_actions.workers")));
        Assert.Equal(BTDBNodeHosting.SingleNode, measurements[(BackendActionsHost.MeterName, instance, "btdb.backend_actions.workers")].NodeId);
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

    [Fact]
    public async Task InitializersCanUseInjectedEventPublisherAndStartQueryAsyncWithoutDeadlocking()
    {
        using var root = new TempDirectory();
        var builder = Microsoft.Extensions.Hosting.Host.CreateApplicationBuilder(new Microsoft.Extensions.Hosting.HostApplicationBuilderSettings
        {
            ContentRootPath = root.Path, DisableDefaults = true
        });
        builder.AddBTDBNode(TestDomain.Options());
        builder.Services.AddBTDBNodeInitializer(async (node, _, cancellation) =>
        {
            Assert.False(node.IsReady);
            // Using BTDBNode's IEventPublisher and StartQueryAsync directly inside an initializer must not deadlock on Ready.
            IEventPublisher events = node;
            var created = await events.PublishAndWaitAsync(new NoteAdded { Text = "via-node-in-initializer" }, cancellation);
            using (await node.StartQueryAsync(cancellation))
                Assert.Equal("via-node-in-initializer", Ambient.Relation<INoteTable>().FindByIdOrDefault(created.Id)?.Text);
            await node.WaitForAppliedAsync(node.LastAppliedEventId, cancellation);
        });
        using var host = builder.Build();
        await host.StartAsync();
        try
        {
            var node = host.Services.GetRequiredService<BTDBNode>();
            await node.WaitUntilReadyAsync().WaitAsync(TestNode.Timeout);
            Assert.True(node.IsReady);
            using (await node.StartQueryAsync())
                Assert.Contains(Ambient.Relation<INoteTable>(), n => n.Text == "via-node-in-initializer");
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task DirectEventPublisherPublishRefreshesActiveAmbientQueryAndBackendActionsWorkOutsideAmbientScope()
    {
        using var root = new TempDirectory();
        await using var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        await node.ReadyAsync();
        var events = node.Services.GetRequiredService<IEventPublisher>();
        var actions = node.Services.GetRequiredService<BackendActions.BackendActions>();

        // Calling DI IEventPublisher inside a query scope refreshes the scope's read snapshot.
        ulong id;
        using (await node.Node.StartQueryAsync())
        {
            Assert.Empty(Ambient.Relation<INoteTable>());
            id = (await events.PublishAndWaitAsync(new NoteAdded { Text = "refreshed" })).Id;
            Assert.Equal("refreshed", Ambient.Relation<INoteTable>().FindByIdOrDefault(id)?.Text);
        }

        // BackendActions.EnqueueAsync works outside an ambient scope via DefaultPublisher.
        Assert.False(Ambient.IsActive);
        await actions.EnqueueAsync(new PingAction { Message = "no-ambient" });
        Assert.Equal("no-ambient", await node.Services.GetRequiredService<PingActionHandler>().Ran.Task.WaitAsync(TestNode.Timeout));

        // GetActionsOverviewAsync exposes the live coordinator overview.
        var overview = await node.Node.GetActionsOverviewAsync().WaitAsync(TestNode.Timeout);
        Assert.NotEqual(Guid.Empty, overview.CoordinatorSession);
        Assert.Contains(overview.Workers, w => w.NodeId == BTDBNodeHosting.SingleNode);
    }

    [Fact]
    public async Task WatchChangesAsyncStreamsInitialChangesHeartbeatsAndStopsOnNodeShutdown()
    {
        using var root = new TempDirectory();
        var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        try
        {
            await node.ReadyAsync();
            using var cts = new CancellationTokenSource(TestNode.Timeout);
            await using var enumerator = node.Node.WatchChangesAsync(TimeSpan.FromMilliseconds(50), cts.Token).GetAsyncEnumerator(cts.Token);

            Assert.True(await enumerator.MoveNextAsync());
            var lastSeen = enumerator.Current.EventId;
            Assert.False(enumerator.Current.IsHeartbeat);

            // Startup background events (such as CoordinatorActivated) may arrive before the first idle heartbeat.
            NodeChangeNotification heartbeat;
            do
            {
                Assert.True(await enumerator.MoveNextAsync());
                heartbeat = enumerator.Current;
                if (!heartbeat.IsHeartbeat)
                {
                    Assert.True(heartbeat.EventId > lastSeen);
                    lastSeen = heartbeat.EventId;
                }
            } while (!heartbeat.IsHeartbeat);
            Assert.Equal(lastSeen, heartbeat.EventId);

            await node.AddNoteAsync("watched");
            NodeChangeNotification changed;
            do
            {
                Assert.True(await enumerator.MoveNextAsync());
                changed = enumerator.Current;
            } while (changed.IsHeartbeat);
            Assert.True(changed.EventId > lastSeen);
            Assert.Equal(node.Node.LastAppliedEventId, changed.EventId);

            // Stopping the node ends WatchChangesAsync cleanly without throwing.
            var next = enumerator.MoveNextAsync().AsTask();
            await node.DisposeAsync();
            Assert.False(await next.WaitAsync(TestNode.Timeout));
        }
        finally
        {
            await node.DisposeAsync();
        }
    }

    [Fact]
    public async Task WatchChangesAsyncOfANodeNotYetReadyEndsWhenTheHostBeginsToStop()
    {
        using var root = new TempDirectory();
        var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
        {
            ContentRootPath = root.Path, DisableDefaults = true
        });
        builder.AddBTDBNode(TestDomain.Options());
        builder.Services.AddBTDBNodeInitializer((_, _, cancellation) => Task.Delay(Timeout.Infinite, cancellation));
        using var host = builder.Build();
        await host.StartAsync();
        var node = host.Services.GetRequiredService<BTDBNode>();
        await using var changes = node.WatchChangesAsync().GetAsyncEnumerator();
        var first = changes.MoveNextAsync().AsTask();
        await Task.Delay(50);
        Assert.False(first.IsCompleted);

        // Only the signal: the node itself stops later, after the server.
        host.Services.GetRequiredService<IHostApplicationLifetime>().StopApplication();
        Assert.False(await first.WaitAsync(TimeSpan.FromSeconds(5)));
        await foreach (var _ in node.WatchChangesAsync()) Assert.Fail("A stopping node starts no stream.");
        await host.StopAsync();
    }

    [Fact]
    public async Task RunWhileLeaderAsyncStopsCleanlyWhenNodeStopsWithoutCallerCancellation()
    {
        using var root = new TempDirectory();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var leaderCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var node = await TestNode.StartAsync(root.Path, TestDomain.Options());
        await node.ReadyAsync();

        var leaderTask = node.Node.RunWhileLeaderAsync(async (_, leader) =>
        {
            entered.TrySetResult();
            try { await Task.Delay(Timeout.Infinite, leader); }
            catch (OperationCanceledException) { leaderCancelled.TrySetResult(); throw; }
        }); // CancellationToken.None

        await entered.Task.WaitAsync(TestNode.Timeout);
        await node.DisposeAsync();
        await leaderCancelled.Task.WaitAsync(TestNode.Timeout);
        await leaderTask.WaitAsync(TestNode.Timeout);
    }

    [Fact]
    public async Task ConfigureEventPublisherPoisonSkippingAndHealthCheckDataWork()
    {
        using var root = new TempDirectory();
        var configured = false;
        var objectDbConfigured = false;
        var options = TestDomain.Options() with
        {
            EnablePoisonEventSkipping = true,
            ConfigureObjectDB = _ => objectDbConfigured = true,
            ConfigureEventPublisher = o =>
            {
                configured = true;
                return o with { MaximumBatchSize = 8 };
            }
        };
        await using var node = await TestNode.StartAsync(root.Path, options);
        await node.ReadyAsync();
        Assert.True(configured);
        Assert.True(objectDbConfigured);
        await node.AddNoteAsync("configured");

        var health = node.Services.GetRequiredService<HealthCheckService>();
        var report = await health.CheckHealthAsync(check => check.Tags.Contains("ready"));
        var entry = report.Entries["btdb-node"];
        Assert.Equal(HealthStatus.Healthy, entry.Status);
        Assert.Equal(BTDBNodeHosting.SingleNode, entry.Data["nodeId"]);
        Assert.Equal(ReplicationNodeRole.Leader.ToString(), entry.Data["role"]);
        Assert.True((ulong)entry.Data["lastAppliedEventId"] >= 1);

        // Operator skip on active leader succeeds for a future event ID.
        Assert.True(await node.Node.SkipEventAsync(node.Node.LastAppliedEventId + 1000, "operator test skip"));
    }
}
