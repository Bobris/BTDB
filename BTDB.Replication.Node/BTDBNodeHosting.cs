using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using BTDB.BackendActions;
using BTDB.Replication.EventLog;
using BTDB.Replication.EventSourcing;
using BTDB.Replication.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace BTDB.Replication.Node;

/// <summary>Marks an ASP.NET Core endpoint, controller, action, Razor Page, SignalR hub or gRPC service to run inside
/// a BTDB ambient query scope (returning <c>503 Service Unavailable</c> while <see cref="BTDBNode.IsReady"/> is false).</summary>
[AttributeUsage(AttributeTargets.Class | AttributeTargets.Method)]
public sealed class BTDBQueryAttribute : Attribute
{
    /// <summary>Catches up before the handler runs, as <see cref="BTDBNodeHosting.WithBTDBCatchUp{TBuilder}"/> does,
    /// so the handler sees every write that returned on any node before the request.</summary>
    public bool CatchUp { get; set; }

    /// <summary>How long <see cref="CatchUp"/> waits before the handler runs anyway on this node's data; positive.</summary>
    public double CatchUpTimeoutSeconds
    {
        get;
        set => field = value > 0 ? value : throw new ArgumentOutOfRangeException(nameof(CatchUpTimeoutSeconds));
    } = BTDBNodeHosting.DefaultCatchUpTimeout.TotalSeconds;
}

/// <summary>Registers a <see cref="BTDBNode"/> with everything it runs on.</summary>
public static class BTDBNodeHosting
{
    /// <summary>The node ID and peer endpoint of a single node, which has no peers.</summary>
    public const string SingleNode = "single-node";

    /// <summary>The routes nodes serve each other (replication and EventLog).</summary>
    public const string PeerRoutePrefix = "/_btdb";

    /// <summary>The <see cref="System.Diagnostics.Metrics.Meter"/> name for node-level metrics.</summary>
    public const string MeterName = "BTDB.Replication.Node";

    /// <summary>All meter names emitted by a <see cref="BTDBNode"/> host (node, replication and backend actions), ready
    /// to pass to OpenTelemetry <c>AddMeter</c>.</summary>
    public static IReadOnlyList<string> MeterNames { get; } =
        [MeterName, ReplicationHosting.MeterName, BackendActionsHost.MeterName];

    sealed class AllowWhenNotReadyMetadata;

    sealed class BTDBQueryMetadata;

    sealed class BTDBCatchUpMetadata(TimeSpan timeout)
    {
        public TimeSpan Timeout { get; } = timeout;
    }

    // Set once a request caught up, so the endpoint filter does not repeat what the middleware did.
    static readonly object CaughtUpKey = new();

    /// <summary>How long <see cref="WithBTDBCatchUp{TBuilder}"/> and <see cref="BTDBQueryAttribute.CatchUp"/> wait for
    /// the catch-up before the handler runs anyway.</summary>
    public static readonly TimeSpan DefaultCatchUpTimeout = TimeSpan.FromSeconds(20);

    sealed class NodeHttpState
    {
        readonly Lock _lock = new();
        readonly List<PathString> _exemptPaths = [];
        int _missingRoutingWarned;

        public bool MiddlewareConfigured { get; set; }

        public void AddExemptPath(string path)
        {
            if (string.IsNullOrWhiteSpace(path)) return;
            var normalized = path.StartsWith('/') ? path : "/" + path;
            if (normalized.Length > 1) normalized = normalized.TrimEnd('/');
            lock (_lock) _exemptPaths.Add(new PathString(normalized));
        }

        public bool MatchesExemptPath(PathString path)
        {
            lock (_lock)
            {
                foreach (var prefix in _exemptPaths)
                    if (path.StartsWithSegments(prefix))
                        return true;
                return false;
            }
        }

        public bool TryMarkMissingRoutingWarned() => Interlocked.Exchange(ref _missingRoutingWarned, 1) == 0;
    }

    sealed class BTDBNodeStartupGuard(NodeSettings settings, NodeHttpState httpState, ILogger<BTDBNode> logger,
        IServer? server = null) : IHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (!httpState.MiddlewareConfigured)
            {
                if (settings.IsCluster)
                    throw new InvalidOperationException("Call app.UseBTDBNode() before starting a clustered web application.");
                if (server != null)
                    logger.LogWarning(
                        "BTDBNode is running in a web application without app.UseBTDBNode(); the 503 readiness gate and [BTDBQuery] middleware are not active.");
            }
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    /// <summary>
    /// Registers the node: its storage (<see cref="NodeStorage"/>), content-addressed blob store
    /// (<see cref="INodeBlobStore"/>), replication and the EventLog (single-node registrations without
    /// <see cref="BTDBNodeOptions.Cluster"/>), the node as <see cref="IReplicationNodeHost"/>,
    /// <see cref="IEventPublisher"/> and hosted service, <see cref="BTDBPeerHttp"/>, backend actions, the "btdb-node"
    /// readiness check (tagged "ready"), node metrics (<see cref="MeterName"/>), <see cref="NodeStorageReport"/>,
    /// <see cref="BTDBNodeJsonContext"/> and Data Protection. When <paramref name="configuration"/> is supplied,
    /// deployment settings (<c>DataDirectory</c>, <c>BlobSpoolDirectory</c>, <c>FlushToDisk</c>,
    /// <c>DataEventLogRetention</c>, <c>ActionWorkerCpu</c>, <c>ActionRunWorker</c>, <c>DeletionDelay</c>,
    /// <c>LeaseDuration</c>, <c>PeerPort</c>, <c>EnablePoisonEventSkipping</c>, <c>DataProtection</c> and
    /// <c>Cluster</c>) are bound from it without reflection. Module initializers of
    /// <see cref="BTDBNodeOptions.DomainAssemblies"/>, <see cref="BTDBNodeOptions.Upgrade"/> and
    /// <see cref="BTDBNodeOptions.Relations"/> are run before discovery. Generated event handlers (when
    /// <see cref="BTDBNodeOptions.Handlers"/> is null) and generated backend action handlers (unless the application
    /// registered its own <see cref="BackendActions.BackendActions"/> before) are registered as singletons using their
    /// source-generated DI factories, unless already registered in the container. <see cref="TimeProvider"/> defaults
    /// to <see cref="TimeProvider.System"/>. Hosted services the application registers later stop before the node,
    /// while the publisher still runs. In a web application call <see cref="UseBTDBNode"/> after building it.
    /// </summary>
    public static TBuilder AddBTDBNode<TBuilder>(this TBuilder builder, BTDBNodeOptions options,
        IConfiguration? configuration = null)
        where TBuilder : IHostApplicationBuilder =>
        AddBTDBNode(builder, options, configuration, out _);

    /// <summary>Same as <see cref="AddBTDBNode{TBuilder}(TBuilder, BTDBNodeOptions, IConfiguration?)"/> and also outputs
    /// the resolved <see cref="BTDBNodeInfo"/> (<c>NodeId</c>, <c>IsCluster</c>, <c>PeerUrl</c>, <c>DataDirectory</c>)
    /// before the host is built.</summary>
    public static TBuilder AddBTDBNode<TBuilder>(this TBuilder builder, BTDBNodeOptions options,
        IConfiguration? configuration, out BTDBNodeInfo nodeInfo)
        where TBuilder : IHostApplicationBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrWhiteSpace(options.ClusterId);
        ArgumentOutOfRangeException.ThrowIfZero(options.ApplicationGeneration);
        var domainAssemblies = CopyNonNull(options.DomainAssemblies);
        var explicitRelations = CopyNonNull(options.Relations);
        var relationNamespaces = CopyNonNull(options.RelationNamespaces);
        var handlerNamespaces = CopyNonNull(options.HandlerNamespaces);
        var services = builder.Services;
        if (services.Any(service => service.ServiceType == typeof(BTDBNode)))
            throw new InvalidOperationException("Register only one BTDB node per host.");

        var resolvedOptions = BindConfiguration(options, configuration);
        if (resolvedOptions.ActionWorkerCpu is <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "ActionWorkerCpu must be positive.");
        if (resolvedOptions.DeletionDelay <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "DeletionDelay must be positive.");
        if (resolvedOptions.LeaseDuration <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options), "LeaseDuration must be positive.");
        if (resolvedOptions.PeerPort is <= 0 or > 65535)
            throw new ArgumentOutOfRangeException(nameof(options), "PeerPort must be between 1 and 65535.");
        var configuredTime = services.LastOrDefault(s => s.ServiceType == typeof(TimeProvider))?.ImplementationInstance as TimeProvider;
        var eventLogOptions = ResolveEventLogOptions(resolvedOptions, configuredTime);
        var cluster = resolvedOptions.Cluster;
        string? normalizedPeerUrl = null;
        if (cluster != null)
        {
            if (string.IsNullOrWhiteSpace(cluster.NodeId) || string.IsNullOrWhiteSpace(cluster.PeerUrl) ||
                string.IsNullOrWhiteSpace(cluster.PeerKey))
                throw new InvalidOperationException("A cluster node needs Cluster:NodeId, Cluster:PeerUrl and Cluster:PeerKey.");
            normalizedPeerUrl = NormalizePeerUrl(cluster.PeerUrl);
        }

        InitializeDomainModules(domainAssemblies, resolvedOptions.Upgrade, explicitRelations);

        var contentRoot = builder.Environment.ContentRootPath;
        var dataDirectory = Path.GetFullPath(resolvedOptions.DataDirectory, contentRoot);
        var spoolDirectory = resolvedOptions.BlobSpoolDirectory is { Length: > 0 } configuredSpool
            ? Path.GetFullPath(configuredSpool, contentRoot)
            : Path.Combine(dataDirectory, "tmp");
        var storage = NodeStorage.Create(resolvedOptions, contentRoot);
        var nodeId = cluster?.NodeId ?? SingleNode;
        var endpoint = normalizedPeerUrl ?? SingleNode;
        nodeInfo = new(resolvedOptions.ClusterId, nodeId, cluster != null, normalizedPeerUrl, dataDirectory);
        var ownActions = !services.Any(service => service.ServiceType == typeof(BackendActions.BackendActions));
        var settings = new NodeSettings(resolvedOptions.ClusterId, nodeId, endpoint, cluster != null, resolvedOptions.ApplicationGeneration,
            explicitRelations, relationNamespaces, handlerNamespaces, resolvedOptions.HandlerFilter,
            resolvedOptions.Upgrade ?? NoUpgrade, resolvedOptions.ConfigureObjectDB, resolvedOptions.TypeNameMapper,
            resolvedOptions.EnablePoisonEventSkipping, resolvedOptions.ConfigureEventPublisher, eventLogOptions.MaxRecordSize, resolvedOptions.Handlers,
            Path.Combine(dataDirectory, "cache"), storage.Canonical, storage.EnsureReadyAsync,
            resolvedOptions.FlushToDisk, resolvedOptions.Checkpoints, resolvedOptions.DeletionDelay,
            resolvedOptions.ActionWorkerCpu, resolvedOptions.ActionRunWorker, resolvedOptions.ConfigureActions, ownActions,
            resolvedOptions.PeerPort);

        services.TryAddSingleton(TimeProvider.System);
        services.AddSingleton(nodeInfo);
        services.AddSingleton<NodeHttpState>();
        services.AddHostedService<BTDBNodeStartupGuard>(); // before BTDB's: verifies UseBTDBNode() first
        services.AddSingleton(storage.Leader);
        services.AddSingleton(storage.EventLog);
        services.AddSingleton(storage.EventMetadata);
        services.AddSingleton(storage);
        services.TryAddSingleton(_ => NodeBlobStore.Create(storage, spoolDirectory, resolvedOptions.FlushToDisk));
        services.AddSingleton(settings);
        services.AddSingleton(sp =>
        {
            var node = sp.GetRequiredService<BTDBNode>();
            return new BTDBPeerHttp(cluster?.PeerKey,
                id => node.TryGetPeerUrl(id, out var url) ? url : null,
                resolvedOptions.ConfigurePeerHttpHandler);
        });
        // The node owns (and disposes) its canonical storage.
        services.AddSingleton(sp => new BTDBNode(settings, sp, sp.GetRequiredService<ReplicationStatus>(),
            sp.GetRequiredService<TimeProvider>(), sp.GetRequiredService<ILogger<BTDBNode>>(),
            sp.GetRequiredService<IHostApplicationLifetime>()));
        services.AddSingleton<IReplicationNodeHost>(sp => sp.GetRequiredService<BTDBNode>());
        services.AddSingleton<IEventPublisher>(sp => sp.GetRequiredService<BTDBNode>());
        services.AddMetrics();
        services.AddSingleton<NodeMetrics>();
        services.ConfigureHttpJsonOptions(json => json.SerializerOptions.TypeInfoResolverChain.Insert(0, BTDBNodeJsonContext.Default));
        var replication = new ReplicationNodeOptions(resolvedOptions.ClusterId, endpoint, TimeSpan.FromMilliseconds(100),
            TimeSpan.FromMilliseconds(250), TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(1), resolvedOptions.ApplicationGeneration,
            ProgressTimeouts: resolvedOptions.ProgressTimeouts);
        if (cluster == null)
        {
            services.AddBTDBReplicationSingleNode(replication, 1000, TimeSpan.FromMilliseconds(250));
            services.AddBTDBEventLogSingleNode(eventLogOptions);
        }
        else
        {
            services.AddBTDBReplication(replication, 1000, TimeSpan.FromMilliseconds(250));
            services.AddBTDBEventLog(normalizedPeerUrl!, cluster.PeerKey, eventLogOptions);
        }
        services.AddHostedService(sp => sp.GetRequiredService<BTDBNode>()); // after BTDB's: stops first
        services.AddHealthChecks().AddCheck<BTDBNodeHealthCheck>("btdb-node", tags: ["ready"]);
        // Empty until the node starts: building it from the handlers would loop when a handler takes it.
        if (ownActions)
        {
            foreach (var action in GeneratedActions.All)
                if (action.CreateFromServices is { } factory &&
                    MatchesHandlerFilter(action.HandlerType, handlerNamespaces, resolvedOptions.HandlerFilter))
                    services.TryAddSingleton(action.HandlerType, factory);
            services.AddSingleton(_ => new BackendActions.BackendActions());
        }
        if (resolvedOptions.Handlers == null)
        {
            foreach (var handler in GeneratedEventHandlers.All)
                if (handler.CreateFromServices is { } factory &&
                    MatchesHandlerFilter(handler.HandlerType, handlerNamespaces, resolvedOptions.HandlerFilter))
                    services.TryAddSingleton(handler.HandlerType, factory);
        }
        services.AddSingleton<NodeActionsService>();
        services.AddHostedService(sp => sp.GetRequiredService<NodeActionsService>()); // after the node: stops first, while the publisher still runs
        services.AddSingleton<NodeStorageReport>();
        if (resolvedOptions.DataProtection)
            storage.PersistKeys(services.AddDataProtection().SetApplicationName(resolvedOptions.ClusterId));
        return builder;
    }

    static T[]? CopyNonNull<T>(IReadOnlyList<T>? items) where T : class
    {
        if (items == null) return null;
        var copy = items.ToArray();
        foreach (var item in copy) ArgumentNullException.ThrowIfNull(item);
        return copy;
    }

    internal static bool MatchesHandlerFilter(Type handlerType, string[]? namespaces, Func<Type, bool>? filter)
    {
        if (namespaces != null)
        {
            var typeNs = handlerType.Namespace;
            var matched = false;
            if (typeNs != null)
                foreach (var ns in namespaces)
                    if (string.Equals(typeNs, ns, StringComparison.Ordinal) ||
                        (typeNs.Length > ns.Length && typeNs.StartsWith(ns, StringComparison.Ordinal) && typeNs[ns.Length] == '.'))
                    {
                        matched = true;
                        break;
                    }
            if (!matched) return false;
        }
        return filter?.Invoke(handlerType) ?? true;
    }

    internal static string NormalizePeerUrl(string peerUrl)
    {
        if (!Uri.TryCreate(peerUrl, UriKind.Absolute, out var uri) ||
            (uri.Scheme != "https" && uri.Scheme != "http") ||
            uri.UserInfo.Length != 0 || uri.Query.Length != 0 || uri.Fragment.Length != 0 || uri.AbsolutePath != "/")
            throw new ArgumentException("Cluster:PeerUrl must be an HTTP or HTTPS origin (scheme, host and optional port).",
                nameof(peerUrl));
        return peerUrl.TrimEnd('/');
    }

    internal static BTDBNodeOptions BindConfiguration(BTDBNodeOptions options, IConfiguration? configuration)
    {
        if (configuration == null) return options;
        var dataDirectory = configuration["DataDirectory"] is { Length: > 0 } configuredDirectory
            ? configuredDirectory
            : options.DataDirectory;
        var blobSpoolDirectory = configuration["BlobSpoolDirectory"] is { Length: > 0 } configuredSpool
            ? configuredSpool
            : options.BlobSpoolDirectory;
        var flushToDisk = ParseOptionalBool(configuration["FlushToDisk"], "FlushToDisk") ?? options.FlushToDisk;
        var dataProtection = ParseOptionalBool(configuration["DataProtection"], "DataProtection") ?? options.DataProtection;
        var enablePoison = ParseOptionalBool(configuration["EnablePoisonEventSkipping"], "EnablePoisonEventSkipping")
            ?? options.EnablePoisonEventSkipping;
        var cluster = BindCluster(options.Cluster, configuration.GetSection("Cluster"));
        var retentionSection = configuration.GetSection("DataEventLogRetention");
        var dataEventLogRetention = retentionSection.Value != null
            ? (retentionSection.Value.Length == 0 ? null : ParseOptionalTimeSpan(retentionSection.Value, "DataEventLogRetention"))
            : options.DataEventLogRetention;
        var actionWorkerCpu = ParseOptionalInt(configuration["ActionWorkerCpu"], "ActionWorkerCpu") ?? options.ActionWorkerCpu;
        var actionRunWorker = ParseOptionalBool(configuration["ActionRunWorker"], "ActionRunWorker") ?? options.ActionRunWorker;
        var deletionDelay = ParseOptionalTimeSpan(configuration["DeletionDelay"], "DeletionDelay") ?? options.DeletionDelay;
        var leaseDuration = ParseOptionalTimeSpan(configuration["LeaseDuration"], "LeaseDuration") ?? options.LeaseDuration;
        var peerPort = ParseOptionalInt(configuration["PeerPort"], "PeerPort") ?? options.PeerPort;
        return options with
        {
            DataDirectory = dataDirectory,
            BlobSpoolDirectory = blobSpoolDirectory,
            Cluster = cluster,
            FlushToDisk = flushToDisk,
            DataEventLogRetention = dataEventLogRetention,
            ActionWorkerCpu = actionWorkerCpu,
            ActionRunWorker = actionRunWorker,
            DeletionDelay = deletionDelay,
            LeaseDuration = leaseDuration,
            PeerPort = peerPort,
            EnablePoisonEventSkipping = enablePoison,
            DataProtection = dataProtection
        };
    }

    static NodeClusterOptions? BindCluster(NodeClusterOptions? existing, IConfigurationSection section)
    {
        var nodeId = NonEmpty(section["NodeId"]);
        var peerUrl = NonEmpty(section["PeerUrl"]);
        var peerKey = NonEmpty(section["PeerKey"]);
        var sharedDirectory = NonEmpty(section["SharedDirectory"]);
        var azure = BindAzure(existing?.Azure, section.GetSection("Azure"));
        if (existing == null && nodeId == null && peerUrl == null && peerKey == null && sharedDirectory == null &&
            azure == null)
            return null;
        return new()
        {
            NodeId = nodeId ?? existing?.NodeId ?? "",
            PeerUrl = peerUrl ?? existing?.PeerUrl ?? "",
            PeerKey = peerKey ?? existing?.PeerKey ?? "",
            SharedDirectory = sharedDirectory ?? existing?.SharedDirectory,
            Azure = azure
        };
    }

    static NodeAzureOptions? BindAzure(NodeAzureOptions? existing, IConfigurationSection section)
    {
        var connectionString = NonEmpty(section["ConnectionString"]);
        var serviceUri = NonEmpty(section["ServiceUri"]);
        var container = NonEmpty(section["Container"]);
        var keyVaultKey = NonEmpty(section["KeyVaultKey"]);
        var createIfNotExists = ParseOptionalBool(section["CreateContainerIfNotExists"], "Cluster:Azure:CreateContainerIfNotExists");
        var hasConfigValues = connectionString != null || serviceUri != null || container != null ||
                              keyVaultKey != null || createIfNotExists != null;
        if (existing == null && !hasConfigValues) return null;
        return new()
        {
            ConnectionString = connectionString ?? existing?.ConnectionString ?? "",
            ServiceUri = serviceUri ?? existing?.ServiceUri ?? "",
            Container = container ?? existing?.Container ?? "",
            KeyVaultKey = keyVaultKey ?? existing?.KeyVaultKey ?? "",
            CreateContainerIfNotExists = createIfNotExists ?? existing?.CreateContainerIfNotExists ?? true
        };
    }

    static string? NonEmpty(string? value) => string.IsNullOrWhiteSpace(value) ? null : value;

    static bool? ParseOptionalBool(string? value, string key)
    {
        if (string.IsNullOrWhiteSpace(value)) return null;
        if (bool.TryParse(value, out var parsed)) return parsed;
        throw new FormatException($"Configuration value '{key}' ('{value}') is not a valid boolean.");
    }

    static int? ParseOptionalInt(string? value, string key)
    {
        if (string.IsNullOrWhiteSpace(value)) return null;
        if (int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)) return parsed;
        throw new FormatException($"Configuration value '{key}' ('{value}') is not a valid integer.");
    }

    static TimeSpan? ParseOptionalTimeSpan(string? value, string key)
    {
        if (string.IsNullOrWhiteSpace(value)) return null;
        if (TimeSpan.TryParse(value, CultureInfo.InvariantCulture, out var parsed)) return parsed;
        throw new FormatException($"Configuration value '{key}' ('{value}') is not a valid TimeSpan.");
    }

    static void InitializeDomainModules(Assembly[]? domainAssemblies, Action<BTDB.ODBLayer.IObjectDBTransaction, ulong>? upgrade,
        Type[]? explicitRelations)
    {
        if (domainAssemblies != null)
            foreach (var assembly in domainAssemblies)
                RuntimeHelpers.RunModuleConstructor(assembly.ManifestModule.ModuleHandle);
        if (upgrade != null)
            RuntimeHelpers.RunModuleConstructor(upgrade.Method.Module.ModuleHandle);
        if (explicitRelations != null)
            foreach (var type in explicitRelations)
                RuntimeHelpers.RunModuleConstructor(type.Module.ModuleHandle);
    }

    internal static EventLogOptions ResolveEventLogOptions(BTDBNodeOptions options, TimeProvider? configuredTime = null)
    {
        if (options.DataEventLogRetention is { } retention && retention <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options.DataEventLogRetention),
                "DataEventLogRetention must be positive, or null to keep forever.");
        var baseOptions = options.EventLog ?? new EventLogOptions();
        if (configuredTime != null && ReferenceEquals(baseOptions.TimeProvider, TimeProvider.System))
            baseOptions = baseOptions with { TimeProvider = configuredTime };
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
    /// <item>In a cluster, maps the peer routes under <see cref="PeerRoutePrefix"/>, answers <c>404 Not Found</c> to
    /// any request for them or for the application's <paramref name="peerOnlyPrefixes"/> that came through a reverse
    /// proxy (recognised by <c>X-Forwarded-For</c> or RFC 7239 <c>Forwarded</c>) or on the wrong port when
    /// <see cref="BTDBNodeOptions.PeerPort"/> is configured, and answers <c>401 Unauthorized</c> to any request for
    /// <paramref name="peerOnlyPrefixes"/> without a valid <c>Authorization: Bearer &lt;PeerKey&gt;</c> header. Outside
    /// cluster mode, requests for <paramref name="peerOnlyPrefixes"/> always answer <c>404 Not Found</c>. Call it before
    /// <c>UseForwardedHeaders</c>, which consumes <c>X-Forwarded-For</c>.</item>
    /// <item>Answers <c>503 Service Unavailable</c> (with <c>Cache-Control: no-store</c> and <c>Retry-After: 1</c>) to
    /// every other request while <see cref="BTDBNode.IsReady"/> is false, so a reverse proxy configured to retry on 503
    /// immediately forwards the request to a ready node. Peer routes, health checks and endpoints marked with
    /// <see cref="AllowWhenNotReady{TBuilder}"/> stay reachable.</item>
    /// <item>Opens an ambient BTDB query scope automatically for any endpoint marked with
    /// <see cref="WithBTDBQuery{TBuilder}"/> or <see cref="BTDBQueryAttribute"/> (working for Minimal APIs, MVC
    /// Controllers, Razor Pages, SignalR hubs and gRPC services), and catches up first for endpoints marked with
    /// <see cref="WithBTDBCatchUp{TBuilder}"/> or <see cref="BTDBQueryAttribute.CatchUp"/>.</item>
    /// </list>
    /// </summary>
    public static WebApplication UseBTDBNode(this WebApplication app, params ReadOnlySpan<string> peerOnlyPrefixes)
    {
        ArgumentNullException.ThrowIfNull(app);
        var settings = app.Services.GetRequiredService<NodeSettings>();
        var node = app.Services.GetRequiredService<BTDBNode>();
        var peerHttp = app.Services.GetRequiredService<BTDBPeerHttp>();
        var httpState = app.Services.GetRequiredService<NodeHttpState>();
        var logger = app.Services.GetRequiredService<ILogger<BTDBNode>>();
        httpState.MiddlewareConfigured = true;
        var appPeerPrefixes = new PathString[peerOnlyPrefixes.Length];
        for (var i = 0; i < peerOnlyPrefixes.Length; i++)
        {
            var prefix = peerOnlyPrefixes[i];
            ArgumentException.ThrowIfNullOrWhiteSpace(prefix);
            appPeerPrefixes[i] = new PathString(prefix.Length > 1 ? prefix.TrimEnd('/') : prefix);
        }
        PathString btdbPeerPrefix = new(PeerRoutePrefix);

        if (settings.IsCluster)
        {
            app.Use((http, next) =>
            {
                var path = http.Request.Path;
                var isBtdbPeer = path.StartsWithSegments(btdbPeerPrefix);
                var isAppPeer = !isBtdbPeer && MatchesAny(path, appPeerPrefixes);
                if (isBtdbPeer || isAppPeer)
                {
                    if (IsProxiedPeerRequest(http) ||
                        settings.PeerPort is { } peerPort && http.Connection.LocalPort != peerPort)
                    {
                        http.Response.StatusCode = StatusCodes.Status404NotFound;
                        return Task.CompletedTask;
                    }
                    if (isAppPeer && !peerHttp.IsAuthorized(http))
                    {
                        http.Response.StatusCode = StatusCodes.Status401Unauthorized;
                        return Task.CompletedTask;
                    }
                }
                return next(http);
            });
            app.MapBTDBReplication().AllowWhenNotReady();
            app.MapBTDBEventLog().AllowWhenNotReady();
        }
        else if (appPeerPrefixes.Length > 0)
        {
            app.Use((http, next) =>
            {
                if (MatchesAny(http.Request.Path, appPeerPrefixes))
                {
                    http.Response.StatusCode = StatusCodes.Status404NotFound;
                    return Task.CompletedTask;
                }
                return next(http);
            });
        }

        PathString[] readyExemptPrefixes = settings.IsCluster ? [btdbPeerPrefix, .. appPeerPrefixes] : [];
        app.Use(async (http, next) =>
        {
            var hasRouting = http.Features.Get<IEndpointFeature>() != null;
            if (!node.IsReady)
            {
                if (!hasRouting && httpState.TryMarkMissingRoutingWarned())
                    logger.LogWarning(
                        "app.UseRouting() appears to run after app.UseBTDBNode(); avoid explicit app.UseRouting() after UseBTDBNode() (or call UseBTDBQuery() after UseRouting()) so AllowWhenNotReady() and [BTDBQuery] metadata are visible.");
                if (!IsAllowedWhenNotReady(http, readyExemptPrefixes, httpState))
                {
                    WriteNotReady(http);
                    return;
                }
            }
            if (hasRouting && RequiresBTDBQuery(http))
            {
                await InvokeWithBTDBQueryAsync(http, next, node);
                return;
            }
            await next(http);
        });
        return app;
    }

    /// <summary>Opens an ambient BTDB query scope for endpoints marked with <see cref="BTDBQueryAttribute"/> or
    /// <see cref="WithBTDBQuery{TBuilder}"/>. Only needed when an application explicitly calls <c>app.UseRouting()</c>
    /// after <see cref="UseBTDBNode"/>; standard <see cref="WebApplication"/> apps get this automatically from
    /// <see cref="UseBTDBNode"/>.</summary>
    public static IApplicationBuilder UseBTDBQuery(this IApplicationBuilder app)
    {
        ArgumentNullException.ThrowIfNull(app);
        var node = app.ApplicationServices.GetRequiredService<BTDBNode>();
        return app.Use(async (http, next) =>
        {
            if (RequiresBTDBQuery(http) && !Ambient.IsActive)
            {
                await InvokeWithBTDBQueryAsync(http, next, node);
                return;
            }
            await next(http);
        });
    }

    static async Task InvokeWithBTDBQueryAsync(HttpContext http, RequestDelegate next, BTDBNode node)
    {
        if (!node.TryStartQuery(out var scope))
        {
            WriteNotReady(http);
            return;
        }
        using (scope)
            if (await CatchUpIfMarkedAsync(http, node))
                await next(http);
    }

    // False when the request was aborted while catching up, or the node met an event its build cannot read and answered
    // 503: its handler must not run.
    static async ValueTask<bool> CatchUpIfMarkedAsync(HttpContext http, BTDBNode node)
    {
        if (CatchUpTimeout(http) is not { } timeout || !http.Items.TryAdd(CaughtUpKey, null)) return true;
        if (!await node.CatchUpBeforeRequestAsync(http.Request.Path.Value, timeout, http.RequestAborted)) return false;
        if (!node.HasStoppedConsuming) return true;
        WriteNotReady(http);
        return false;
    }

    static TimeSpan? CatchUpTimeout(HttpContext http)
    {
        var metadata = http.GetEndpoint()?.Metadata;
        if (metadata?.GetMetadata<BTDBCatchUpMetadata>() is { } marked) return marked.Timeout;
        return metadata?.GetMetadata<BTDBQueryAttribute>() is { CatchUp: true } attribute
            ? TimeSpan.FromSeconds(attribute.CatchUpTimeoutSeconds)
            : null;
    }

    /// <summary>Registers a startup initializer that runs after event replay and replication readiness, before
    /// <see cref="BTDBNode.IsReady"/> becomes true and <see cref="BTDBNode.Ready"/> completes.</summary>
    public static IServiceCollection AddBTDBNodeInitializer<TInitializer>(this IServiceCollection services)
        where TInitializer : class, IBTDBNodeInitializer
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddSingleton<IBTDBNodeInitializer, TInitializer>();
        return services;
    }

    /// <summary>Registers a delegate startup initializer that runs after event replay and replication readiness, before
    /// <see cref="BTDBNode.IsReady"/> becomes true and <see cref="BTDBNode.Ready"/> completes.</summary>
    public static IServiceCollection AddBTDBNodeInitializer(this IServiceCollection services,
        Func<BTDBNode, EventPublisher, CancellationToken, Task> initialize)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(initialize);
        services.AddSingleton<IBTDBNodeInitializer>(new DelegateNodeInitializer(initialize));
        return services;
    }

    sealed class DelegateNodeInitializer(Func<BTDBNode, EventPublisher, CancellationToken, Task> initialize)
        : IBTDBNodeInitializer
    {
        public Task InitializeAsync(BTDBNode node, EventPublisher publisher, CancellationToken cancellation) =>
            initialize(node, publisher, cancellation);
    }

    /// <summary>Maps the storage report endpoints (<c>GET {prefix}</c> and <c>GET {prefix}/versions</c>). When
    /// <paramref name="allowWhenNotReady"/> is true (the default), both routes stay reachable while the node is not
    /// ready; pass <c>false</c> when authorization on the returned group reads from the database (so requests receive
    /// <c>503 Service Unavailable</c> until ready). Returns the route group so the application can attach administrator
    /// authorization or filters.</summary>
    public static RouteGroupBuilder MapBTDBStorageEndpoints(this IEndpointRouteBuilder endpoints,
        string prefix = "/storage", bool allowWhenNotReady = true)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(prefix);
        var group = endpoints.MapGroup(prefix);
        if (allowWhenNotReady)
        {
            group.AllowWhenNotReady();
            endpoints.ServiceProvider.GetService<NodeHttpState>()?.AddExemptPath(prefix);
        }
        group.MapGet("", (NodeStorageReport report, CancellationToken cancellation) => report.ReadAsync(cancellation));
        group.MapGet("/versions", (NodeStorageReport report, CancellationToken cancellation) => report.ReadVersionsAsync(cancellation));
        return group;
    }

    /// <summary>Maps <c>GET {pattern}</c> returning <see cref="NodeClusterStatusDto"/> (safe even while not ready).
    /// Returns the endpoint builder so the application can attach authorization or filters.</summary>
    public static RouteHandlerBuilder MapBTDBClusterStatusEndpoint(this IEndpointRouteBuilder endpoints,
        string pattern = "/cluster", bool allowWhenNotReady = true)
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(pattern);
        var route = endpoints.MapGet(pattern, (BTDBNode node) => node.GetClusterStatus());
        if (allowWhenNotReady)
        {
            route.AllowWhenNotReady();
            endpoints.ServiceProvider.GetService<NodeHttpState>()?.AddExemptPath(pattern);
        }
        return route;
    }

    /// <summary>Maps <c>GET {pattern}</c> returning the backend actions coordinator's <see cref="ActionsOverview"/>
    /// (answering <c>503 Service Unavailable</c> while the coordinator is unreachable). Returns the endpoint builder so
    /// the application can attach administrator authorization or filters.</summary>
    public static RouteHandlerBuilder MapBTDBActionsOverviewEndpoint(this IEndpointRouteBuilder endpoints,
        string pattern = "/actions/overview")
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        ArgumentException.ThrowIfNullOrWhiteSpace(pattern);
        return endpoints.MapGet(pattern, async (BTDBNode node, CancellationToken cancellation) =>
        {
            try { return Results.Ok(await node.GetActionsOverviewAsync(cancellation)); }
            catch (IOException) { return Results.StatusCode(StatusCodes.Status503ServiceUnavailable); }
        });
    }

    /// <summary>Maps the liveness and readiness probes. Liveness runs no checks so a restoring or catching-up node is
    /// never killed for it; readiness runs every check tagged <c>ready</c> (replication and the node). Both stay
    /// reachable while the node is not ready.</summary>
    public static TBuilder MapBTDBHealthChecks<TBuilder>(this TBuilder endpoints, string livePath = "/health/live",
        string readyPath = "/health/ready")
        where TBuilder : IEndpointRouteBuilder
    {
        ArgumentNullException.ThrowIfNull(endpoints);
        var httpState = endpoints.ServiceProvider.GetService<NodeHttpState>();
        httpState?.AddExemptPath(livePath);
        httpState?.AddExemptPath(readyPath);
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
    /// <see cref="BTDBNode.IsReady"/> is false. Works for Minimal APIs, MVC Controllers, Razor Pages, SignalR hubs and
    /// gRPC services when <see cref="UseBTDBNode"/> is registered (and also via an endpoint filter fallback for Minimal
    /// APIs).</summary>
    public static TBuilder WithBTDBQuery<TBuilder>(this TBuilder builder)
        where TBuilder : IEndpointConventionBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        builder.WithMetadata(new BTDBQueryMetadata());
        return builder.AddEndpointFilter(async (context, next) =>
        {
            if (Ambient.IsActive) return await next(context);
            var node = context.HttpContext.RequestServices.GetRequiredService<BTDBNode>();
            if (!node.TryStartQuery(out var scope))
            {
                WriteNotReady(context.HttpContext);
                return Results.Empty;
            }
            using (scope)
                return await next(context);
        });
    }

    /// <summary>
    /// Opens a BTDB query scope for the endpoint's handler, as <see cref="WithBTDBQuery{TBuilder}"/> does, and first
    /// catches up (<see cref="BTDBNode.CatchUpAsync"/>): the handler sees every write that returned on any node before
    /// the request, such as a push that the load balancer sent to another node. The catch-up waits at most
    /// <paramref name="timeout"/> (<see cref="DefaultCatchUpTimeout"/>, 20 s, when null). When it fails or takes
    /// longer, the handler still runs and reads this node's data, which may miss recent events, and the node logs a
    /// warning and counts it in <c>btdb.node.catch_up.failures</c>. A request aborted meanwhile ends without running
    /// the handler. An application that prefers an error to a possibly stale read calls <c>Ambient.CatchUpAsync</c>
    /// itself.
    /// </summary>
    public static TBuilder WithBTDBCatchUp<TBuilder>(this TBuilder builder, TimeSpan? timeout = null)
        where TBuilder : IEndpointConventionBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        var limit = timeout ?? DefaultCatchUpTimeout;
        if (limit <= TimeSpan.Zero && limit != System.Threading.Timeout.InfiniteTimeSpan)
            throw new ArgumentOutOfRangeException(nameof(timeout));
        builder.WithMetadata(new BTDBQueryMetadata(), new BTDBCatchUpMetadata(limit));
        return builder.AddEndpointFilter(async (context, next) =>
        {
            var http = context.HttpContext;
            var node = http.RequestServices.GetRequiredService<BTDBNode>();
            if (Ambient.IsActive)
                return await CatchUpIfMarkedAsync(http, node) ? await next(context) : Results.Empty;
            if (!node.TryStartQuery(out var scope))
            {
                WriteNotReady(http);
                return Results.Empty;
            }
            using (scope)
                return await CatchUpIfMarkedAsync(http, node) ? await next(context) : Results.Empty;
        });
    }

    /// <summary>Maps common BTDB event-publishing exceptions on Minimal API endpoints or route groups to HTTP status
    /// codes: <see cref="ArgumentException"/> to <c>400 Bad Request</c>, <see cref="EventTooLargeException"/> to
    /// <c>413 Payload Too Large</c>, and the <see cref="TimeoutException"/> of a node that stopped consuming (wrapping
    /// <see cref="EventConsumptionStoppedException"/>) to <c>503 Service Unavailable</c> with
    /// <c>Cache-Control: no-store</c> and <c>Retry-After: 1</c>.</summary>
    public static TBuilder WithBTDBExceptionMapping<TBuilder>(this TBuilder builder)
        where TBuilder : IEndpointConventionBuilder
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.AddEndpointFilter(async (context, next) =>
        {
            try
            {
                return await next(context);
            }
            catch (ArgumentException invalid)
            {
                return Results.BadRequest(invalid.Message);
            }
            catch (EventTooLargeException tooLarge)
            {
                return Results.Problem(tooLarge.Message, statusCode: StatusCodes.Status413PayloadTooLarge);
            }
            catch (TimeoutException stopped) when (stopped.InnerException is EventConsumptionStoppedException)
            {
                WriteNotReady(context.HttpContext);
                return Results.Empty;
            }
        });
    }

    static bool IsProxiedPeerRequest(HttpContext http) =>
        http.Request.Headers.ContainsKey("X-Forwarded-For") ||
        http.Request.Headers.ContainsKey("Forwarded");

    static void WriteNotReady(HttpContext http)
    {
        http.Response.Headers.CacheControl = "no-store";
        http.Response.Headers.RetryAfter = "1";
        http.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
    }

    static bool RequiresBTDBQuery(HttpContext http)
    {
        var endpoint = http.GetEndpoint();
        return endpoint?.Metadata.GetMetadata<BTDBQueryMetadata>() != null ||
               endpoint?.Metadata.GetMetadata<BTDBQueryAttribute>() != null ||
               endpoint?.Metadata.GetMetadata<BTDBCatchUpMetadata>() != null;
    }

    static bool MatchesAny(PathString path, PathString[] prefixes)
    {
        foreach (var prefix in prefixes)
            if (path.StartsWithSegments(prefix))
                return true;
        return false;
    }

    static bool IsAllowedWhenNotReady(HttpContext http, PathString[] peerPrefixes, NodeHttpState httpState)
    {
        if (MatchesAny(http.Request.Path, peerPrefixes)) return true;
        var endpoint = http.GetEndpoint();
        if (endpoint != null)
            return endpoint.Metadata.GetMetadata<AllowWhenNotReadyMetadata>() != null ||
                   endpoint.DisplayName == "Health checks";
        return httpState.MatchesExemptPath(http.Request.Path);
    }
}
