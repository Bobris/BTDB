using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using BTDB.Replication.EventLog;
using Xunit;

namespace BTDB.Replication.Test.EventLog;

/// <summary>Nodes publish concurrently and follow the topic live while random nodes lose the peer network or their
/// storage for a while, or restart, and storage mutations fail ambiguously, which moves ownership between them.</summary>
public class EventLogClusterChaosTest
{
    const string Topic = "events";
    static readonly string[] Names = ["a", "b", "c"];

    public static IEnumerable<object[]> Seeds() => Enumerable.Range(1, 12).Select(seed => new object[] { seed });

    static byte[] Payload(int node, int generation, int i) => [(byte)node, (byte)generation, (byte)(i >> 8), (byte)i, 7, 7];

    /// <summary>Storage mutations also randomly time out without effect or lose their response. Every publication
    /// that returned an offset is stored there; a publication cut short by its node's
    /// restart is stored at most once; the records of each publisher session commit in call order; and every live
    /// reader sees a gap-free prefix of the stored history. Bounds asked on any node, several at a time, cover every
    /// receipt completed before the call.</summary>
    [Theory]
    [MemberData(nameof(Seeds))]
    public async Task PublicationsCommitOnceInCallOrderUnderPartitionsAndRestarts(int seed)
    {
        const int perNode = 150;
        var random = new Random(seed);
        var storage = new FaultyEventLogStorage();
        var faults = random.Next(4) * 4; // percent of storage mutations that time out or lose their response
        var faultRandom = new Random(-seed);
        // Some creates stall, as a slow request does, so a late successor create can meet a merged and deleted name.
        storage.BeforeMutation = operation =>
        {
            int stall;
            lock (faultRandom) stall = operation.Kind == "create" && faultRandom.Next(5) == 0 ? faultRandom.Next(1, 100) : 0;
            return stall == 0 ? default : new(Task.Delay(stall));
        };
        storage.Fault = _ =>
        {
            lock (faultRandom)
                return faultRandom.Next(100) switch
                {
                    var n when n < faults / 2 => StorageFault.TimeoutWithoutEffect,
                    var n when n < faults => StorageFault.LoseResponse,
                    _ => StorageFault.None
                };
        };
        await using var cluster = new EventLogCluster(storage);
        var options = EventLogCluster.FastOptions with
        {
            SplitCap = 512, SealFreeSpace = 128, MergeFanOut = 2, MergeLevels = 2,
            MergeInterval = TimeSpan.FromMilliseconds(20), DeletionDelay = TimeSpan.FromMilliseconds(random.Next(2) * random.Next(0, 50))
        };
        var services = Names.Select(name => cluster.Start(name, options)).ToArray();
        var generations = new int[Names.Length];
        using var stop = new CancellationTokenSource();
        using var readStop = new CancellationTokenSource();
        var pauses = Names.Select(_ => random.Next(1, 4)).ToArray();
        var restarts = random.Next(2) == 0;
        // node, generation, i → offset, or null when the outcome is unknown
        var outcomes = new List<(int Node, int Generation, int I, ulong? Offset)>[Names.Length];
        long receiptEnd = 0; // one past the highest offset any publication returned so far
        void Received(ulong offset)
        {
            for (var seen = Interlocked.Read(ref receiptEnd); seen < (long)offset + 1;
                 seen = Interlocked.Read(ref receiptEnd))
                if (Interlocked.CompareExchange(ref receiptEnd, (long)offset + 1, seen) == seen) break;
        }
        var publishers = Names.Select((_, node) => Task.Run(async () =>
        {
            var mine = outcomes[node] = [];
            var i = 0;
            while (i < perNode)
            {
                var generation = Volatile.Read(ref generations[node]);
                var pending = new List<(int I, Task<ulong> Offset)>();
                try
                {
                    var topic = Volatile.Read(ref services[node]).GetTopic(Topic);
                    for (; i < perNode; i++)
                    {
                        pending.Add((i, topic.PublishAsync(Payload(node, generation, i)).AsTask()));
                        if (i % pauses[node] == 0) await Task.Delay(1);
                    }
                }
                catch (ObjectDisposedException)
                {
                }
                foreach (var (index, offset) in pending)
                {
                    try
                    {
                        var known = await offset;
                        Received(known);
                        mine.Add((node, generation, index, known));
                    }
                    catch (ObjectDisposedException)
                    {
                        mine.Add((node, generation, index, null));
                    }
                }
                if (i < perNode)
                    while (Volatile.Read(ref generations[node]) == generation) await Task.Delay(1);
            }
        })).ToArray();
        var readers = Names.Select((name, node) => Task.Run(async () =>
        {
            var seen = new List<EventLogRecord>();
            while (!readStop.IsCancellationRequested)
            {
                try
                {
                    await foreach (var record in Volatile.Read(ref services[node]).GetTopic(Topic)
                                       .ReadAsync((ulong)seen.Count, null, readStop.Token))
                        seen.Add(new(record.Offset, record.Payload.ToArray()));
                }
                catch (OperationCanceledException) when (readStop.IsCancellationRequested)
                {
                }
                catch (Exception)
                {
                    await Task.Delay(5);
                }
            }
            return seen;
        })).ToArray();
        var staleBounds = new ConcurrentQueue<string>();
        var boundsCheckers = Names.Select((_, node) => Task.Run(async () =>
        {
            while (!readStop.IsCancellationRequested)
            {
                var floor = (ulong)Interlocked.Read(ref receiptEnd);
                try
                {
                    var topic = Volatile.Read(ref services[node]).GetTopic(Topic);
                    var calls = Enumerable.Range(0, 4).Select(_ => topic.GetBoundsAsync(readStop.Token).AsTask()).ToArray();
                    foreach (var bounds in await Task.WhenAll(calls))
                        if (bounds.Next < floor) staleBounds.Enqueue($"node {node}: next {bounds.Next} below {floor}");
                }
                catch (Exception)
                {
                    // Storage or peers unreachable, a restart, or the end of the test.
                }
                await Task.Delay(2);
            }
        })).ToArray();
        var chaos = Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                var victim = random.Next(Names.Length);
                var name = Names[victim];
                switch (random.Next(restarts ? 4 : 3))
                {
                    case 0:
                        cluster.Nodes[name].Storage.Unavailable = true;
                        await Task.Delay(random.Next(5, 400));
                        cluster.Nodes[name].Storage.Unavailable = false;
                        break;
                    case 3:
                        await cluster.Stop(name);
                        await Task.Delay(random.Next(0, 50));
                        Volatile.Write(ref services[victim], cluster.Start(name, options));
                        Interlocked.Increment(ref generations[victim]);
                        break;
                    default:
                        cluster.Transport.Partition(name);
                        await Task.Delay(random.Next(5, 400));
                        cluster.Transport.Heal(name);
                        break;
                }
                await Task.Delay(random.Next(0, 100));
            }
        });
        var all = Task.WhenAll(publishers);
        await Task.WhenAny(all, Task.Delay(TimeSpan.FromSeconds(3)));
        await stop.CancelAsync();
        await chaos;
        await all.WaitAsync(TimeSpan.FromSeconds(30));

        var records = await new EventLogStorageReader(cluster.Storage, Topic, options.MergeLevels).ReadAllAsync();
        Assert.Equal(Enumerable.Range(0, records.Count).Select(i => (ulong)i), records.Select(r => r.Offset));
        var stored = records.Select(r => Convert.ToHexString(r.Payload.Span)).ToList();
        Assert.Equal(stored.Count, stored.Distinct().Count());
        var position = stored.Select((payload, offset) => (payload, offset)).ToDictionary(p => p.payload, p => p.offset);
        foreach (var (node, generation, i, offset) in outcomes.SelectMany(o => o))
        {
            var payload = Convert.ToHexString(Payload(node, generation, i));
            if (offset is { } known) Assert.True(position.TryGetValue(payload, out var at) && at == (int)known,
                $"Seed {seed}: {node}/{generation}/{i} returned {known}");
        }
        foreach (var session in records.GroupBy(r => (r.Payload.Span[0], r.Payload.Span[1])))
        {
            var order = session.Select(r => (r.Payload.Span[2] << 8) | r.Payload.Span[3]).ToList();
            Assert.True(order.SequenceEqual(order.Order()), $"Seed {seed}: session {session.Key} out of call order");
        }
        Assert.Equal(outcomes.Sum(o => o.Count(x => x.Offset != null)) +
                     outcomes.Sum(o => o.Count(x => x.Offset == null && position.ContainsKey(
                         Convert.ToHexString(Payload(x.Node, x.Generation, x.I))))), records.Count);

        await Task.Delay(300);
        await readStop.CancelAsync();
        var seens = new List<List<EventLogRecord>>();
        foreach (var reader in readers) seens.Add(await reader.WaitAsync(TimeSpan.FromSeconds(30)));
        await Task.WhenAll(boundsCheckers).WaitAsync(TimeSpan.FromSeconds(30));
        Assert.True(staleBounds.IsEmpty, $"Seed {seed}: {string.Join("; ", staleBounds.Take(5))}");
        // A publication cut short by a restart has an unknown outcome and may still land after the history above was
        // read, so readers are compared with the history read after they stopped.
        var latest = await new EventLogStorageReader(cluster.Storage, Topic, options.MergeLevels).ReadAllAsync();
        Assert.True(records.Select(r => Convert.ToHexString(r.Payload.Span))
            .SequenceEqual(latest.Take(records.Count).Select(r => Convert.ToHexString(r.Payload.Span))), $"Seed {seed}: history changed");
        foreach (var seen in seens)
        {
            Assert.True(seen.Count <= latest.Count, $"Seed {seed}: reader saw more than stored");
            for (var i = 0; i < seen.Count; i++)
            {
                Assert.Equal((ulong)i, seen[i].Offset);
                Assert.True(latest[i].Payload.Span.SequenceEqual(seen[i].Payload.Span), $"Seed {seed}: read {i}");
            }
        }
    }
}
