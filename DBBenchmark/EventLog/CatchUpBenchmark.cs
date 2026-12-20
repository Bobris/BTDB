using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Azure.Identity;
using Azure.Storage.Blobs;
using BTDB.Replication.Azure;
using BTDB.Replication.EventLog;
using BTDB.Replication.Http;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DBBenchmark.EventLog;

/// Catch-up latency (Doc/ReplicationCatchUpPlan.md, section 12): N event log nodes in this process talk over loopback
/// HTTP and share one storage, and every node follows the topic. A catch-up is what EventPublisher.CatchUpAsync does at
/// the event log: learn the topic's end (GetBoundsAsync().Next), then wait until this node's reader delivered it.
/// Closed-loop callers catch up on the topic's owner or on another node while publications arrive open-loop at a fixed
/// rate, round-robin over the nodes. Each scenario reports catch-up latency (and the part spent learning the end), the
/// bounds requests the nodes received per catch-up, the storage reads and writes per second, and the publications'
/// receipt latency; a row with no callers is the baseline for the last. Storage is in memory, optionally with a fixed
/// delay per request, unless --account names an Azure account (DefaultAzureCredential).
/// Options: --nodes 3 --seconds 5 --size 256 --callers 1,16,256 --rates 0,100,1000,5000 --storage-ms 0
/// --account name --container eventlog-bench.
static class CatchUpBenchmark
{
    const string TopicName = "catchup";

    public static async Task RunAsync(string[] args)
    {
        int nodes = 3, seconds = 5, size = 256;
        int[] callers = [1, 16, 256], rates = [0, 100, 1000, 5000];
        double storageMs = 0;
        string? account = null;
        var containerName = "eventlog-bench";
        for (var i = 0; i + 1 < args.Length; i += 2)
        {
            var value = args[i + 1];
            switch (args[i])
            {
                case "--nodes": nodes = int.Parse(value, CultureInfo.InvariantCulture); break;
                case "--seconds": seconds = int.Parse(value, CultureInfo.InvariantCulture); break;
                case "--size": size = Math.Max(8, int.Parse(value, CultureInfo.InvariantCulture)); break;
                case "--callers": callers = Numbers(value); break;
                case "--rates": rates = Numbers(value); break;
                case "--storage-ms": storageMs = double.Parse(value, CultureInfo.InvariantCulture); break;
                case "--account": account = value; break;
                case "--container": containerName = value; break;
                default: throw new ArgumentException("Unknown option " + args[i]);
            }
        }
        IEventLogStorage inner;
        if (account != null)
        {
            var options = new BlobClientOptions();
            options.Retry.MaxRetries = 0;
            var container = new BlobServiceClient(new Uri($"https://{account}.blob.core.windows.net"),
                new DefaultAzureCredential(), options).GetBlobContainerClient(containerName);
            await container.CreateIfNotExistsAsync();
            inner = new AzureEventLogStorage(container, "catchup-" + Guid.NewGuid().ToString("N"));
        }
        else inner = new InMemoryEventLogStorage();
        var storage = new CountingStorage(inner, TimeSpan.FromMilliseconds(storageMs));

        var apps = new List<WebApplication>();
        var logs = new List<IEventLog>();
        var services = new List<EventLogService>();
        var boundsRequests = new long[nodes];
        for (var n = 0; n < nodes; n++)
        {
            var endpoint = $"http://127.0.0.1:{FreePort()}";
            var builder = WebApplication.CreateSlimBuilder();
            builder.Logging.ClearProviders();
            builder.WebHost.UseKestrel().UseUrls(endpoint);
            builder.Services.AddSingleton<IEventLogStorage>(storage);
            builder.Services.AddBTDBEventLog(endpoint, "benchmark");
            var app = builder.Build();
            var node = n;
            app.Use((http, next) =>
            {
                if (http.Request.Path.StartsWithSegments("/_btdb/eventlog/v1/bounds"))
                    Interlocked.Increment(ref boundsRequests[node]);
                return next(http);
            });
            app.MapBTDBEventLog();
            await app.StartAsync();
            apps.Add(app);
            logs.Add(app.Services.GetRequiredService<IEventLog>());
            services.Add(app.Services.GetRequiredService<EventLogService>());
        }
        await logs[0].GetTopic(TopicName).PublishAsync(new byte[size]); // create the topic and pick its owner
        var owner = services.FindIndex(service => service.IsOwner(TopicName));
        if (owner < 0) throw new InvalidOperationException("No node owns the topic.");
        var other = (owner + 1) % nodes;

        using var stop = new CancellationTokenSource();
        var start = (await logs[owner].GetTopic(TopicName).GetBoundsAsync()).Next;
        var followers = logs.Select(_ => new Follower(start)).ToArray();
        var readers = logs.Select((log, n) => Task.Run(async () =>
        {
            try
            {
                await foreach (var record in log.GetTopic(TopicName).ReadAsync(start, null, stop.Token))
                    followers[n].Delivered(record.Offset + 1);
            }
            catch (OperationCanceledException) { }
        })).ToArray();
        await Task.Delay(500); // let subscriptions reach the owner

        async Task<string> Scenario(string where, int node, int callerCount, int rate, int duration)
        {
            var requestsBefore = Enumerable.Range(0, nodes).Sum(n => Interlocked.Read(ref boundsRequests[n]));
            var propertiesBefore = storage.Properties;
            var writesBefore = storage.Writes;
            var origin = Stopwatch.GetTimestamp();
            var end = origin + duration * Stopwatch.Frequency;
            var catchUps = new ConcurrentBag<(double Total, double Learn)>();
            var receipts = new ConcurrentBag<double>();
            var errors = 0;
            var calls = Enumerable.Range(0, callerCount).Select(_ => Task.Run(async () =>
            {
                var topic = logs[node].GetTopic(TopicName);
                while (Stopwatch.GetTimestamp() < end)
                {
                    var began = Stopwatch.GetTimestamp();
                    try
                    {
                        var target = (await topic.GetBoundsAsync()).Next;
                        var learned = Stopwatch.GetTimestamp();
                        await followers[node].WaitAsync(target);
                        catchUps.Add((Ms(Stopwatch.GetTimestamp() - began), Ms(learned - began)));
                    }
                    catch (Exception) when (!stop.IsCancellationRequested)
                    {
                        Interlocked.Increment(ref errors);
                    }
                }
            })).ToArray();
            var publications = new List<Task>();
            if (rate > 0)
            {
                var payload = new byte[size];
                for (var k = 0; ; k++)
                {
                    var due = origin + (long)(k * (double)Stopwatch.Frequency / rate);
                    if (due >= end) break;
                    while (Stopwatch.GetTimestamp() < due)
                        if (due - Stopwatch.GetTimestamp() > Stopwatch.Frequency / 500) await Task.Delay(1);
                        else Thread.SpinWait(50);
                    // Open loop: latency counts from the scheduled time, so queueing behind slow commits is included.
                    publications.Add(logs[k % nodes].GetTopic(TopicName).PublishAsync(payload).AsTask().ContinueWith(t =>
                    {
                        if (t.IsCompletedSuccessfully) receipts.Add(Ms(Stopwatch.GetTimestamp() - due));
                        else Interlocked.Increment(ref errors);
                    }, TaskScheduler.Default));
                }
            }
            await Task.WhenAll(calls);
            await Task.WhenAll(publications);
            var elapsed = Ms(Stopwatch.GetTimestamp() - origin) / 1000;
            var requests = Enumerable.Range(0, nodes).Sum(n => Interlocked.Read(ref boundsRequests[n])) - requestsBefore;
            var count = catchUps.Count;
            return JsonSerializer.Serialize(new
            {
                kind = "catchup", nodes, storage = account != null ? "azure" : "memory", storageMs, size, rate, where,
                callers = callerCount, seconds = elapsed, errors, catchUps = count,
                catchUpsPerSecond = count / elapsed,
                catchUp = Summary(catchUps.Select(c => c.Total)), learn = Summary(catchUps.Select(c => c.Learn)),
                boundsRequests = requests, boundsPerCatchUp = count == 0 ? 0 : (double)requests / count,
                propertiesReadsPerSecond = (storage.Properties - propertiesBefore) / elapsed,
                writesPerSecond = (storage.Writes - writesBefore) / elapsed,
                receipt = Summary(receipts)
            });
        }

        await Scenario("warm-up", other, 16, 100, 1);
        foreach (var rate in rates)
        {
            if (rate > 0) Console.WriteLine(await Scenario("none", owner, 0, rate, seconds));
            foreach (var (where, node) in new[] { ("owner", owner), ("other", other) })
            foreach (var count in callers)
            {
                await Task.Delay(200);
                Console.WriteLine(await Scenario(where, node, count, rate, seconds));
            }
        }
        stop.Cancel();
        await Task.WhenAll(readers);
        foreach (var app in apps) await app.DisposeAsync();
    }

    static int[] Numbers(string value) =>
        value.Split(',').Select(part => int.Parse(part, CultureInfo.InvariantCulture)).ToArray();

    static double Ms(long ticks) => ticks * 1000.0 / Stopwatch.Frequency;

    static object Summary(IEnumerable<double> values)
    {
        var ordered = values.Order().ToArray();
        double Q(double q) => ordered[Math.Min(ordered.Length - 1, (int)Math.Ceiling(q * ordered.Length) - 1)];
        return ordered.Length == 0 ? new { count = 0 } : new
        {
            count = ordered.Length, p50 = Q(.5), p99 = Q(.99), p999 = Q(.999), max = ordered[^1]
        };
    }

    static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    /// The end of what one node's reader delivered, and a signal replaced on every record, as a publisher's applied
    /// position wakes its waiters.
    sealed class Follower(ulong start)
    {
        long _delivered = (long)start;
        TaskCompletionSource _signal = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Delivered(ulong next)
        {
            Volatile.Write(ref _delivered, (long)next);
            Interlocked.Exchange(ref _signal, new(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();
        }

        public async ValueTask WaitAsync(ulong next)
        {
            while (true)
            {
                var signal = Volatile.Read(ref _signal);
                if ((ulong)Volatile.Read(ref _delivered) >= next) return;
                await signal.Task.ConfigureAwait(false);
            }
        }
    }

    /// Counts property reads (tail checks) and writes, and optionally delays every request as remote storage would.
    sealed class CountingStorage(IEventLogStorage inner, TimeSpan delay) : IEventLogStorage
    {
        long _properties, _writes;
        public long Properties => Interlocked.Read(ref _properties);
        public long Writes => Interlocked.Read(ref _writes);

        ValueTask PauseAsync(CancellationToken cancellation) =>
            delay > TimeSpan.Zero ? new(Task.Delay(delay, cancellation)) : ValueTask.CompletedTask;

        public async ValueTask<EventLogBlob?> ReadAsync(string key, CancellationToken cancellation)
        {
            await PauseAsync(cancellation);
            return await inner.ReadAsync(key, cancellation);
        }

        public async ValueTask<EventLogBlobProperties?> GetPropertiesAsync(string key, CancellationToken cancellation)
        {
            Interlocked.Increment(ref _properties);
            await PauseAsync(cancellation);
            return await inner.GetPropertiesAsync(key, cancellation);
        }

        public async ValueTask ReadRangeAsync(string key, string version, long offset, Memory<byte> destination,
            CancellationToken cancellation)
        {
            await PauseAsync(cancellation);
            await inner.ReadRangeAsync(key, version, offset, destination, cancellation);
        }

        public async ValueTask<EventLogWriteResult> WriteAsync(string key, string? expectedVersion,
            ReadOnlyMemory<byte> content, EventLogOwner? owner, string? sha256, CancellationToken cancellation)
        {
            Interlocked.Increment(ref _writes);
            await PauseAsync(cancellation);
            return await inner.WriteAsync(key, expectedVersion, content, owner, sha256, cancellation);
        }

        public async ValueTask<EventLogWriteResult> SetOwnerAsync(string key, string expectedVersion, EventLogOwner owner,
            CancellationToken cancellation)
        {
            Interlocked.Increment(ref _writes);
            await PauseAsync(cancellation);
            return await inner.SetOwnerAsync(key, expectedVersion, owner, cancellation);
        }

        public IAsyncEnumerable<EventLogObjectInfo> ListAsync(string prefix, CancellationToken cancellation) =>
            inner.ListAsync(prefix, cancellation);

        public async ValueTask<string?> ScheduleDeletionAsync(string key, string version, TimeSpan deletionDelay,
            CancellationToken cancellation)
        {
            await PauseAsync(cancellation);
            return await inner.ScheduleDeletionAsync(key, version, deletionDelay, cancellation);
        }

        public async ValueTask<bool> DeleteAsync(string key, string version, CancellationToken cancellation)
        {
            await PauseAsync(cancellation);
            return await inner.DeleteAsync(key, version, cancellation);
        }
    }
}
