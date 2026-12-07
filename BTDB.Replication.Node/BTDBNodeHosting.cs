using BTDB.Replication.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BTDB.Replication.Node;

/// <summary>Registers a <see cref="BTDBNode"/> with everything it runs on.</summary>
public static class BTDBNodeHosting
{
    /// <summary>The node ID and peer endpoint of a single node, which has no peers.</summary>
    public const string SingleNode = "single-node";

    /// <summary>The routes nodes serve each other (replication and EventLog).</summary>
    public const string PeerRoutePrefix = "/_btdb";

    /// <summary>
    /// Registers the node: its storage (<see cref="NodeStorage"/>), replication and the EventLog (single-node
    /// registrations without <see cref="BTDBNodeOptions.Cluster"/>), the node as <see cref="IReplicationNodeHost"/> and
    /// hosted service, backend actions, the "btdb-node" readiness check (tagged "ready"), <see cref="NodeStorageReport"/>
    /// and Data Protection. <see cref="BackendActions.BackendActions"/> registers every generated handler, resolved from
    /// the container, unless the application registered its own before. <see cref="TimeProvider"/> defaults to
    /// <see cref="TimeProvider.System"/>. Hosted services the application registers later stop before the node, while
    /// the publisher still runs. In a web application call <see cref="UseBTDBNode"/> after building it.
    /// </summary>
    public static TBuilder AddBTDBNode<TBuilder>(this TBuilder builder, BTDBNodeOptions options)
        where TBuilder : IHostApplicationBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ClusterId);
        ArgumentNullException.ThrowIfNull(options.Relations);
        ArgumentNullException.ThrowIfNull(options.Handlers);
        var services = builder.Services;
        if (services.Any(service => service.ServiceType == typeof(BTDBNode)))
            throw new InvalidOperationException("Register only one BTDB node per host.");
        var cluster = options.Cluster;
        if (cluster != null && (string.IsNullOrWhiteSpace(cluster.NodeId) || string.IsNullOrWhiteSpace(cluster.PeerUrl) ||
                                string.IsNullOrWhiteSpace(cluster.PeerKey)))
            throw new InvalidOperationException("A cluster node needs Cluster:NodeId, Cluster:PeerUrl and Cluster:PeerKey.");
        var contentRoot = builder.Environment.ContentRootPath;
        var storage = NodeStorage.Create(options, contentRoot);
        var nodeId = cluster?.NodeId ?? SingleNode;
        var endpoint = cluster?.PeerUrl ?? SingleNode;
        Type[] relations = [.. options.Relations, .. BackendActions.BackendActions.RelationTypes.Where(type => !options.Relations.Contains(type))];
        var settings = new NodeSettings(options.ClusterId, nodeId, endpoint, cluster != null, options.ApplicationGeneration,
            relations, options.Upgrade ?? NoUpgrade, options.Handlers,
            Path.Combine(Path.GetFullPath(options.DataDirectory, contentRoot), "cache"), storage.Canonical, options.FlushToDisk,
            options.Checkpoints, options.DeletionDelay, options.ConfigureActions);

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(storage.Leader);
        services.AddSingleton(storage.EventLog);
        services.AddSingleton(storage.EventMetadata);
        services.AddSingleton(storage);
        services.AddSingleton(settings);
        // The node owns (and disposes) its canonical storage.
        services.AddSingleton(sp => new BTDBNode(settings, sp, sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<BTDBNode>>(), sp.GetRequiredService<IHostApplicationLifetime>()));
        services.AddSingleton<IReplicationNodeHost>(sp => sp.GetRequiredService<BTDBNode>());
        var replication = new ReplicationNodeOptions(options.ClusterId, endpoint, TimeSpan.FromMilliseconds(100),
            TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(1), options.ApplicationGeneration);
        if (cluster == null)
        {
            services.AddBTDBReplicationSingleNode(replication, 1000, TimeSpan.FromMilliseconds(250));
            services.AddBTDBEventLogSingleNode(options.EventLog);
        }
        else
        {
            services.AddBTDBReplication(replication, 1000, TimeSpan.FromMilliseconds(250));
            services.AddBTDBEventLog(cluster.PeerUrl, cluster.PeerKey, options.EventLog);
        }
        services.AddHostedService(sp => sp.GetRequiredService<BTDBNode>()); // after BTDB's: stops first
        services.AddHealthChecks().AddCheck<BTDBNodeHealthCheck>("btdb-node", tags: ["ready"]);
        services.TryAddSingleton(sp => new BackendActions.BackendActions().RegisterGenerated(sp.GetRequiredService));
        services.AddHostedService<NodeActionsService>(); // after the node: stops first, while the publisher still runs
        services.AddSingleton<NodeStorageReport>();
        if (options.DataProtection)
            storage.PersistKeys(services.AddDataProtection().SetApplicationName(options.ClusterId));
        return builder;
    }

    static void NoUpgrade(BTDB.ODBLayer.IObjectDBTransaction transaction, ulong fromGeneration) { }

    /// <summary>
    /// In a cluster, maps the peer routes and answers 404 to any request for them, or for the application's own
    /// <paramref name="peerOnlyPrefixes"/>, that came through a reverse proxy: nodes call each other directly, and a proxy
    /// always adds X-Forwarded-For, which a client cannot remove. The peer key stays the actual authentication. Call it
    /// before <c>UseForwardedHeaders</c>, which consumes that header. Does nothing on a single node.
    /// </summary>
    public static WebApplication UseBTDBNode(this WebApplication app, params ReadOnlySpan<string> peerOnlyPrefixes)
    {
        ArgumentNullException.ThrowIfNull(app);
        if (!app.Services.GetRequiredService<NodeSettings>().IsCluster) return app;
        string[] prefixes = [PeerRoutePrefix, .. peerOnlyPrefixes];
        app.Use((http, next) =>
        {
            if (http.Request.Headers.ContainsKey("X-Forwarded-For"))
                foreach (var prefix in prefixes)
                    if (http.Request.Path.StartsWithSegments(prefix))
                    {
                        http.Response.StatusCode = StatusCodes.Status404NotFound;
                        return Task.CompletedTask;
                    }
            return next(http);
        });
        app.MapBTDBReplication();
        app.MapBTDBEventLog();
        return app;
    }
}
