using BTDB.BackendActions;
using BTDB.Replication.EventLog;
using BTDB.Replication.EventSourcing;
using BTDB.Replication.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;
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

    sealed class AllowWhenNotReadyMetadata;

    /// <summary>
    /// Registers the node: its storage (<see cref="NodeStorage"/>), replication and the EventLog (single-node
    /// registrations without <see cref="BTDBNodeOptions.Cluster"/>), the node as <see cref="IReplicationNodeHost"/> and
    /// hosted service, backend actions, the "btdb-node" readiness check (tagged "ready"), <see cref="NodeStorageReport"/>
    /// and Data Protection. When <paramref name="configuration"/> is supplied, <c>DataDirectory</c>, <c>FlushToDisk</c>,
    /// <c>DataEventLogRetention</c> and <c>Cluster</c> are bound from it. Generated event handlers (when <see cref="BTDBNodeOptions.Handlers"/> is
    /// null) and generated backend action handlers (unless the application registered its own
    /// <see cref="BackendActions.BackendActions"/> before) are registered as singletons using their source-generated
    /// DI factories, unless already registered in the container. <see cref="TimeProvider"/> defaults to
    /// <see cref="TimeProvider.System"/>. Hosted services the application registers later stop before the node, while
    /// the publisher still runs. In a web application call <see cref="UseBTDBNode"/> after building it.
    /// </summary>
    public static TBuilder AddBTDBNode<TBuilder>(this TBuilder builder, BTDBNodeOptions options,
        IConfiguration? configuration = null)
        where TBuilder : IHostApplicationBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ClusterId);
        Type[]? explicitRelations = null;
        if (options.Relations != null)
        {
            explicitRelations = options.Relations.ToArray();
            foreach (var type in explicitRelations) ArgumentNullException.ThrowIfNull(type);
        }
        string[]? relationNamespaces = null;
        if (options.RelationNamespaces != null)
        {
            relationNamespaces = options.RelationNamespaces.ToArray();
            foreach (var ns in relationNamespaces) ArgumentNullException.ThrowIfNull(ns);
        }
        var services = builder.Services;
        if (services.Any(service => service.ServiceType == typeof(BTDBNode)))
            throw new InvalidOperationException("Register only one BTDB node per host.");

        var resolvedOptions = BindConfiguration(options, configuration);
        var eventLogOptions = ResolveEventLogOptions(resolvedOptions);
        var cluster = resolvedOptions.Cluster;
        if (cluster != null && (string.IsNullOrWhiteSpace(cluster.NodeId) || string.IsNullOrWhiteSpace(cluster.PeerUrl) ||
                                string.IsNullOrWhiteSpace(cluster.PeerKey)))
            throw new InvalidOperationException("A cluster node needs Cluster:NodeId, Cluster:PeerUrl and Cluster:PeerKey.");
        var contentRoot = builder.Environment.ContentRootPath;
        var storage = NodeStorage.Create(resolvedOptions, contentRoot);
        var nodeId = cluster?.NodeId ?? SingleNode;
        var endpoint = cluster?.PeerUrl ?? SingleNode;
        var ownActions = !services.Any(service => service.ServiceType == typeof(BackendActions.BackendActions));
        var settings = new NodeSettings(resolvedOptions.ClusterId, nodeId, endpoint, cluster != null, resolvedOptions.ApplicationGeneration,
            explicitRelations, relationNamespaces, resolvedOptions.Upgrade ?? NoUpgrade, resolvedOptions.Handlers,
            Path.Combine(Path.GetFullPath(resolvedOptions.DataDirectory, contentRoot), "cache"), storage.Canonical,
            resolvedOptions.FlushToDisk, resolvedOptions.Checkpoints, resolvedOptions.DeletionDelay,
            resolvedOptions.ConfigureActions, ownActions);

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(storage.Leader);
        services.AddSingleton(storage.EventLog);
        services.AddSingleton(storage.EventMetadata);
        services.AddSingleton(storage);
        services.AddSingleton(settings);
        // The node owns (and disposes) its canonical storage.
        services.AddSingleton(sp => new BTDBNode(settings, sp, sp.GetRequiredService<ReplicationStatus>(),
            sp.GetRequiredService<TimeProvider>(), sp.GetRequiredService<ILogger<BTDBNode>>(),
            sp.GetRequiredService<IHostApplicationLifetime>()));
        services.AddSingleton<IReplicationNodeHost>(sp => sp.GetRequiredService<BTDBNode>());
        var replication = new ReplicationNodeOptions(resolvedOptions.ClusterId, endpoint, TimeSpan.FromMilliseconds(100),
            TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(1), resolvedOptions.ApplicationGeneration);
        if (cluster == null)
        {
            services.AddBTDBReplicationSingleNode(replication, 1000, TimeSpan.FromMilliseconds(250));
            services.AddBTDBEventLogSingleNode(eventLogOptions);
        }
        else
        {
            services.AddBTDBReplication(replication, 1000, TimeSpan.FromMilliseconds(250));
            services.AddBTDBEventLog(cluster.PeerUrl, cluster.PeerKey, eventLogOptions);
        }
        services.AddHostedService(sp => sp.GetRequiredService<BTDBNode>()); // after BTDB's: stops first
        services.AddHealthChecks().AddCheck<BTDBNodeHealthCheck>("btdb-node", tags: ["ready"]);
        // Empty until the node starts: building it from the handlers would loop when a handler takes it.
        if (ownActions)
        {
            foreach (var action in GeneratedActions.All)
                if (action.CreateFromServices is { } factory)
                    services.TryAddSingleton(action.HandlerType, factory);
            services.AddSingleton(_ => new BackendActions.BackendActions());
        }
        if (resolvedOptions.Handlers == null)
        {
            foreach (var handler in GeneratedEventHandlers.All)
                if (handler.CreateFromServices is { } factory)
                    services.TryAddSingleton(handler.HandlerType, factory);
        }
        services.AddHostedService<NodeActionsService>(); // after the node: stops first, while the publisher still runs
        services.AddSingleton<NodeStorageReport>();
        if (resolvedOptions.DataProtection)
            storage.PersistKeys(services.AddDataProtection().SetApplicationName(resolvedOptions.ClusterId));
        return builder;
    }

    internal static BTDBNodeOptions BindConfiguration(BTDBNodeOptions options, IConfiguration? configuration)
    {
        if (configuration == null) return options;
        var dataDirectory = configuration["DataDirectory"] is { Length: > 0 } configuredDirectory
            ? configuredDirectory
            : options.DataDirectory;
        var flushToDisk = configuration.GetValue<bool?>("FlushToDisk") ?? options.FlushToDisk;
        var cluster = options.Cluster ?? configuration.GetSection("Cluster").Get<NodeClusterOptions>();
        var retentionSection = configuration.GetSection("DataEventLogRetention");
        var dataEventLogRetention = retentionSection.Value != null
            ? (retentionSection.Value.Length == 0 ? null : configuration.GetValue<TimeSpan?>("DataEventLogRetention"))
            : options.DataEventLogRetention;
        return new()
        {
            ClusterId = options.ClusterId,
            ApplicationGeneration = options.ApplicationGeneration,
            Relations = options.Relations,
            RelationNamespaces = options.RelationNamespaces,
            Handlers = options.Handlers,
            Upgrade = options.Upgrade,
            DataDirectory = dataDirectory,
            Cluster = cluster,
            FlushToDisk = flushToDisk,
            DataEventLogRetention = dataEventLogRetention,
            EventLog = options.EventLog,
            ConfigureActions = options.ConfigureActions,
            Checkpoints = options.Checkpoints,
            DeletionDelay = options.DeletionDelay,
            DataProtection = options.DataProtection,
            AzureCredential = options.AzureCredential
        };
    }

    internal static EventLogOptions ResolveEventLogOptions(BTDBNodeOptions options)
    {
        if (options.DataEventLogRetention is { } retention && retention <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options.DataEventLogRetention),
                "DataEventLogRetention must be positive, or null to keep forever.");
        var baseOptions = options.EventLog ?? new EventLogOptions();
        if (options.DataEventLogRetention is not { } maxAge)
            return baseOptions;
        var dataRetention = new EventLogRetention(MaxAge: maxAge);
        var existing = baseOptions.Retention;
        return baseOptions with
        {
            Retention = topic => existing?.Invoke(topic) ?? (topic == BTDBNode.DataTopic ? dataRetention : null)
        };
    }

    static void NoUpgrade(BTDB.ODBLayer.IObjectDBTransaction transaction, ulong fromGeneration) { }

    /// <summary>
    /// Adds the node's HTTP middleware:
    /// <list type="bullet">
    /// <item>In a cluster, maps the peer routes and answers 404 to any request for them, or for the application's own
    /// <paramref name="peerOnlyPrefixes"/>, that came through a reverse proxy (recognised by <c>X-Forwarded-For</c>).
    /// Call it before <c>UseForwardedHeaders</c>, which consumes that header.</item>
    /// <item>Answers <c>503 Service Unavailable</c> to every other request while <see cref="BTDBNode.IsReady"/> is false,
    /// so a reverse proxy configured to retry on 503 immediately forwards the request to a ready node. Peer routes,
    /// health checks and endpoints marked with <see cref="AllowWhenNotReady{TBuilder}"/> stay reachable.</item>
    /// </list>
    /// </summary>
    public static WebApplication UseBTDBNode(this WebApplication app, params ReadOnlySpan<string> peerOnlyPrefixes)
    {
        ArgumentNullException.ThrowIfNull(app);
        var settings = app.Services.GetRequiredService<NodeSettings>();
        var node = app.Services.GetRequiredService<BTDBNode>();
        string[] prefixes = settings.IsCluster ? [PeerRoutePrefix, .. peerOnlyPrefixes] : peerOnlyPrefixes.ToArray();
        if (settings.IsCluster)
        {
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
            app.MapBTDBReplication().AllowWhenNotReady();
            app.MapBTDBEventLog().AllowWhenNotReady();
        }
        app.Use((http, next) =>
        {
            if (!node.IsReady && !IsAllowedWhenNotReady(http, prefixes))
            {
                http.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
                return Task.CompletedTask;
            }
            return next(http);
        });
        return app;
    }

    /// <summary>Maps the liveness and readiness probes. Liveness runs no checks so a restoring or catching-up node is
    /// never killed for it; readiness runs every check tagged <c>ready</c> (replication and the node). Both stay
    /// reachable while the node is not ready.</summary>
    public static TBuilder MapBTDBHealthChecks<TBuilder>(this TBuilder endpoints, string livePath = "/health/live",
        string readyPath = "/health/ready")
        where TBuilder : IEndpointRouteBuilder
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        endpoints.MapHealthChecks(livePath, new HealthCheckOptions { Predicate = _ => false }).AllowWhenNotReady();
        endpoints.MapHealthChecks(readyPath, new HealthCheckOptions { Predicate = check => check.Tags.Contains("ready") })
            .AllowWhenNotReady();
        return endpoints;
    }

    /// <summary>Lets an endpoint run while <see cref="BTDBNode.IsReady"/> is false instead of answering 503.</summary>
    public static TBuilder AllowWhenNotReady<TBuilder>(this TBuilder builder)
        where TBuilder : IEndpointConventionBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.WithMetadata(new AllowWhenNotReadyMetadata());
    }

    /// <summary>Opens a BTDB query scope for the endpoint's handler; answers <c>503 Service Unavailable</c> while
    /// <see cref="BTDBNode.IsReady"/> is false.</summary>
    public static TBuilder WithBTDBQuery<TBuilder>(this TBuilder builder)
        where TBuilder : IEndpointConventionBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddEndpointFilter(async (context, next) =>
        {
            var node = context.HttpContext.RequestServices.GetRequiredService<BTDBNode>();
            if (!node.TryStartQuery(out var scope))
                return Results.StatusCode(StatusCodes.Status503ServiceUnavailable);
            using (scope)
                return await next(context);
        });
    }

    static bool IsAllowedWhenNotReady(HttpContext http, string[] peerPrefixes)
    {
        foreach (var prefix in peerPrefixes)
            if (http.Request.Path.StartsWithSegments(prefix))
                return true;
        var endpoint = http.GetEndpoint();
        return endpoint?.Metadata.GetMetadata<AllowWhenNotReadyMetadata>() != null ||
               endpoint?.DisplayName == "Health checks";
    }
}
