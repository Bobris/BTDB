using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using BTDB.KVDBLayer;
using BTDB.Replication.Test.Simulation;
using Xunit;
using NativeNode = BTDB.Replication.Test.TrlPrefixComparerTest.Node;
using TrlStorage = BTDB.Replication.Test.CanonicalTrlPublisherTest.Storage;
using Fault = BTDB.Replication.Test.CanonicalTrlPublisherTest.Fault;

namespace BTDB.Replication.Test;

public partial class ReplicationNodeCoordinatorTest
{
    sealed class Cluster : IAsyncDisposable
    {
        public readonly DeterministicScheduler Clock = new(801);
        public readonly TrlStorage Trls = new();
        public readonly InProcessReplicationPeerTransport Transport = new();
        public readonly HashSet<string> Isolated = new(StringComparer.Ordinal);
        // Leaders answer as if they restored a checkpoint later than their schema commit, which they never replayed.
        public bool LeadersForgotSchema;
        public readonly List<Host> Nodes = new();
        public LeaderRecord Record = new("1", """
            {"format":1,"clusterId":"cluster","term":1,"revision":1,"applicationGeneration":1,
             "databaseNames":["main"],"sessionId":"seed","peerEndpoint":"seed","apiKey":"seed"}
            """);
        string? _lease;
        long _expiry;
        int _leaseNumber;
        public static string Genesis(uint id) => $"{id}.trl";

        public static async Task<Cluster> Create()
        {
            var cluster = new Cluster();
            using var seed = await NativeNode.Create(false);
            await seed.Write(1, 1);
            var authority = new LeaseAuthority(cluster.Clock.CreateScope("seed"), 0, TimeSpan.Zero);
            authority.AcceptSuccess(authority.BeginRequest(), TimeSpan.FromSeconds(1));
            using var publisher = new CanonicalTrlPublisher(seed.Db, seed.Capture, cluster.Trls, authority, 1, Genesis);
            Assert.Equal(TrlPublishResult.Published, await publisher.PublishNextAsync());
            return cluster;
        }

        public Host Start(string name, bool unavailable = false, ulong generation = 1, bool coordinatesMain = true, ulong inputEnd = 42, long? compactionTicks = null, long? progressTimeoutTicks = null, bool blockActivation = false, long restartDelayTicks = 1, bool failCheckpoint = false, bool maintain = false, long checkpointDelayTicks = 0, bool smallLogs = false, bool leaderChannel = false, bool schemaAfterRestore = false, ulong? awaitingSchemaFrom = null)
        {
            var host = new Host(this, name);
            host.SchemaAfterRestore = schemaAfterRestore;
            host.AwaitedFrom = awaitingSchemaFrom;
            host.ServesLeaderChannel = leaderChannel;
            host.Generation = generation;
            host.InputEnd = inputEnd;
            host.CompactionTicks = compactionTicks;
            host.ProgressTimeoutTicks = progressTimeoutTicks;
            host.RestartDelayTicks = restartDelayTicks;
            host.FailCheckpoint = failCheckpoint;
            host.Maintain = maintain;
            host.SmallLogs = smallLogs;
            host.Storage.SimulateCheckpoints = maintain;
            host.Storage.CheckpointDelayTicks = checkpointDelayTicks;
            host.Storage.FailCheckpoint = failCheckpoint;
            if (blockActivation) host.Storage.HoldWrites = new();
            host.CoordinatesMain = coordinatesMain;
            host.Storage.Unavailable = unavailable;
            Nodes.Add(host);
            host.Start();
            return host;
        }

        // The injected scheduler owns callbacks, not xUnit's synchronization context. All test providers finish
        // synchronously except explicitly held responses, keeping each virtual-time pump deterministic.
        public void Advance(long ticks) => WithoutContext(() => Clock.AdvanceBy(TimeSpan.FromTicks(ticks)));

        // Releasing held responses or cancelling from xUnit's context would queue node continuations to the
        // thread pool, racing the deterministic pump. Without a context they run inline, before the next Advance.
        public void WithoutContext(Action action)
        {
            var previous = SynchronizationContext.Current;
            SynchronizationContext.SetSynchronizationContext(null);
            try { action(); }
            finally { SynchronizationContext.SetSynchronizationContext(previous); }
        }

        public async Task<ulong> RestoreEvent()
        {
            using var files = new InMemoryReplicationFileStorage();
            var inventory = await CanonicalTrlInventory.DiscoverAsync(Trls, new(Genesis(1), 1));
            await using var collection = new ReplicationFileSet(files, inventory);
            await collection.InitializeAsync();
            using var db = await BTreeKeyValueDB.OpenAsync(new KeyValueDBOptions
            {
                FileCollection = collection, Compression = new NoCompressionStrategy(), CompactorScheduler = null
            });
            using var read = db.StartReadOnlyTransaction();
            return read.GetCommitUlong();
        }

        public async ValueTask DisposeAsync()
        {
            WithoutContext(() =>
            {
                foreach (var node in Nodes)
                {
                    node.Paused = false;
                    node.Cancellation.Cancel();
                    node.Storage.HoldWrites?.TrySetResult();
                }
            });
            Advance(20); // A stopping leader waits out its grants before it releases the lease.
            foreach (var node in Nodes)
            {
                try { await node.Run; }
                catch (OperationCanceledException) { }
                node.Db?.Dispose();
                if (node.Collection != null) await node.Collection.DisposeAsync();
                node.Files.Dispose();
                node.Cancellation.Dispose();
            }
        }

        public sealed class Store(Cluster cluster) : IReplicationLeaderStorage, IReplicationStorage
        {
            public IAsyncEnumerable<TrlHead> EnumerateTrlsAsync(CancellationToken cancellation) => cluster.Trls.EnumerateTrlsAsync(cancellation);
            public IAsyncEnumerable<RemoteFile> EnumerateAsync(CancellationToken cancellation) =>
                FailCheckpoint || SimulateCheckpoints ? AsyncEnumerable.Empty<RemoteFile>() : cluster.Trls.EnumerateAsync(cancellation);
            public ValueTask<int> ReadAsync(RemoteFile file, ulong offset, Memory<byte> buffer, CancellationToken cancellation) => cluster.Trls.ReadAsync(file, offset, buffer, cancellation);
            public ValueTask EnsurePureValuesAsync(uint id, KeyIndexFileSource source, CancellationToken cancellation) =>
                SimulateCheckpoints ? ValueTask.CompletedTask : cluster.Trls.EnsurePureValuesAsync(id, source, cancellation);
            public bool FailCheckpoint;
            public int CheckpointAttempts, CheckpointsPublished;
            public long CheckpointDelayTicks, WriteDelayTicks, TransferDelayTicks;
            // The canonical TRL fixture has no immutable-file store; record published KVI identities instead.
            public bool SimulateCheckpoints;
            readonly List<uint> _keyIndexes = new();
            public async ValueTask PublishKeyIndexAsync(uint id, KeyIndexSnapshot snapshot, IReadOnlyDictionary<uint, uint> map, CancellationToken cancellation)
            {
                CheckpointAttempts++;
                if (FailCheckpoint) throw new IOException("Checkpoint upload unavailable.");
                if (CheckpointDelayTicks != 0) await DelayAsync(CheckpointDelayTicks, cancellation).ConfigureAwait(false);
                if (SimulateCheckpoints) _keyIndexes.Add(id);
                else await cluster.Trls.PublishKeyIndexAsync(id, snapshot, map, cancellation).ConfigureAwait(false);
                CheckpointsPublished++;
            }
            // Virtual-time transfer duration: completes from the deterministic scheduler, cancellable like a real request.
            DeterministicScheduler.Scope? _delays;
            static int _delayScopes;
            async ValueTask DelayAsync(long ticks, CancellationToken cancellation)
            {
                var scope = _delays ??= cluster.Clock.CreateScope($"storage-delay-{Interlocked.Increment(ref _delayScopes)}");
                var done = new TaskCompletionSource();
                using var timer = scope.Schedule(TimeSpan.FromTicks(ticks), () => done.TrySetResult(), "storage transfer");
                // Synchronous continuations keep the rest of the operation inside the deterministic pump.
                using var registration = cancellation.Register(() => done.TrySetCanceled(cancellation));
                await done.Task.ConfigureAwait(false);
            }
            public IAsyncEnumerable<RemoteMaintenanceFile> EnumerateMaintenanceAsync(CancellationToken cancellation) =>
                SimulateCheckpoints ? _keyIndexes.Select(id => new RemoteMaintenanceFile($"{id}.kvi", id, KVFileType.KeyIndex, "1")).ToAsyncEnumerable()
                : FailCheckpoint ? AsyncEnumerable.Empty<RemoteMaintenanceFile>() // Only ID allocation lists before the failing upload.
                : cluster.Trls.EnumerateMaintenanceAsync(cancellation);
            public ValueTask DeleteAsync(RemoteMaintenanceFile file, CancellationToken cancellation) => cluster.Trls.DeleteAsync(file, cancellation);
            public ValueTask<bool> ProtectPureValuesAsync(uint id, KeyIndexFileSource source, CancellationToken cancellation) =>
                SimulateCheckpoints ? ValueTask.FromResult(true) : cluster.Trls.ProtectPureValuesAsync(id, source, cancellation);

            public bool Unavailable;
            public TaskCompletionSource? HoldWrites;
            public bool IgnoreWriteCancellation;
            public int Renews;
            public int Acquires, Transfers, Releases;
            public bool FailRelease;
            void Check(CancellationToken cancellation)
            {
                cancellation.ThrowIfCancellationRequested();
                if (Unavailable) throw new IOException("Node cannot reach Blob storage.");
            }
            public async ValueTask TransferAsync(string currentHandle, string proposedHandle, CancellationToken cancellation)
            {
                Check(cancellation);
                if (TransferDelayTicks != 0) await DelayAsync(TransferDelayTicks, cancellation).ConfigureAwait(false);
                if (cluster._lease != currentHandle || cluster._expiry <= cluster.Clock.Elapsed.Ticks) throw new IOException("Stale transfer.");
                Transfers++;
                cluster._lease = proposedHandle;
            }
            public ValueTask ReleaseAsync(string handle, CancellationToken cancellation)
            {
                Releases++;
                Check(cancellation);
                if (FailRelease) throw new IOException("Release lost.");
                if (cluster._lease == handle) cluster._lease = null;
                return ValueTask.CompletedTask;
            }
            public ValueTask<LeaseGrant?> AcquireAsync(CancellationToken cancellation)
            {
                Check(cancellation);
                Acquires++;
                if (cluster._lease != null && cluster._expiry > cluster.Clock.Elapsed.Ticks) return ValueTask.FromResult<LeaseGrant?>(null);
                cluster._lease = (++cluster._leaseNumber).ToString();
                cluster._expiry = cluster.Clock.Elapsed.Ticks + 100;
                return ValueTask.FromResult<LeaseGrant?>(new(cluster._lease, TimeSpan.FromTicks(100)));
            }
            public ValueTask<TimeSpan?> RenewAsync(string handle, CancellationToken cancellation)
            {
                Check(cancellation);
                Renews++;
                if (handle != cluster._lease || cluster._expiry <= cluster.Clock.Elapsed.Ticks) return ValueTask.FromResult<TimeSpan?>(null);
                cluster._expiry = cluster.Clock.Elapsed.Ticks + 100;
                return ValueTask.FromResult<TimeSpan?>(TimeSpan.FromTicks(100));
            }
            public ValueTask<LeaderRecord> ReadAsync(CancellationToken cancellation)
            { Check(cancellation); return ValueTask.FromResult(cluster.Record); }
            public ValueTask<LeaderWriteOutcome> WriteAsync(string handle, string token, string json, CancellationToken cancellation)
            {
                Check(cancellation);
                if (handle != cluster._lease || cluster._expiry <= cluster.Clock.Elapsed.Ticks || token != cluster.Record.Token)
                    return ValueTask.FromResult(LeaderWriteOutcome.Rejected);
                cluster.Record = new((int.Parse(token) + 1).ToString(), json);
                return ValueTask.FromResult(LeaderWriteOutcome.Applied);
            }
            public ValueTask<TrlObjectState?> ReadAsync(string key, CancellationToken cancellation)
            { Check(cancellation); return cluster.Trls.ReadAsync(key, cancellation); }
            public ValueTask ReadRangeAsync(string key, string token, uint offset, Memory<byte> destination, CancellationToken cancellation)
            { Check(cancellation); return cluster.Trls.ReadRangeAsync(key, token, offset, destination, cancellation); }
            public async ValueTask<TrlWriteResult> WriteAsync(TrlWrite write, CancellationToken cancellation)
            {
                Check(cancellation);
                if (WriteDelayTicks != 0) await DelayAsync(WriteDelayTicks, cancellation).ConfigureAwait(false);
                if (HoldWrites != null)
                {
                    if (IgnoreWriteCancellation) await HoldWrites.Task.ConfigureAwait(false);
                    else await HoldWrites.Task.WaitAsync(cancellation).ConfigureAwait(false);
                }
                Check(cancellation);
                return await cluster.Trls.WriteAsync(write, cancellation).ConfigureAwait(false);
            }
        }
    }

    sealed class Host : IReplicationNodeHost, IKeyValueDBLogger
    {
        readonly string _name;
        readonly DeterministicScheduler.Scope _scope;
        readonly object _progressLock = new();
        LeaderTrlProgress? _progress;
        int _session;
        public readonly InMemoryReplicationFileStorage Files = new();
        public readonly TransactionLogCapture Capture = new();
        public readonly CancellationTokenSource Cancellation = new();
        public readonly Cluster.Store Storage;
        public readonly PeerTransport Peers;
        public BTreeKeyValueDB? Db;
        public ReplicationFileSet? Collection;
        public readonly ReplicationStatus Status = new();
        public readonly ReplicationPresence Presence = new();
        public ReplicationLeadership? Leadership;
        public ReplicationLeaderChannel? Channel;
        public bool ServesLeaderChannel;
        public ReplicationNodeCoordinator Coordinator = null!;
        public Task Run = null!;
        public int Restarts, Applied, Initializations, Compactions, LocalKvis;
        public long? CompactionTicks, ProgressTimeoutTicks;
        public long RestartDelayTicks;
        public bool FailCheckpoint, Maintain, SmallLogs;
        public bool ConflictingRestore;
        public int FatalRestarts;
        public string? FatalReason;
        public LeaseSessionController Leases = null!;
        public ulong InputEnd = 42;
        public bool SchemaOnActivation;
        public PreparedHandoff? PreparedUpgrade { get; set; }
        public readonly List<string> Detached = new();
        public bool Paused { set => _scope.Paused = value; }
        public ulong Generation = 1;
        public bool CoordinatesMain = true;
        public bool SchemaAfterRestore;
        public ulong? AwaitedFrom;
        public ulong? AwaitingSchemaFrom(string database) => AwaitedFrom;
        public readonly List<string> Removed = new();

        public Host(Cluster cluster, string name)
        {
            _name = name;
            _scope = cluster.Clock.CreateScope(name);
            Storage = new(cluster);
            Peers = new(cluster, name);
        }
        public void Start()
        {
            if (ServesLeaderChannel)
            {
                Leadership ??= new(_scope);
                Channel ??= new(Leadership);
            }
            var leases = Leases = new LeaseSessionController(Storage, _scope, 0, TimeSpan.Zero);
            Coordinator = new(new("cluster", _name, TimeSpan.FromTicks(10), TimeSpan.FromTicks(20),
                TimeSpan.FromTicks(15), TimeSpan.FromTicks(10), Generation, CompactionTicks is { } ticks ? TimeSpan.FromTicks(ticks) : null,
                ProgressTimeoutTicks is { } timeout ? new(TimeSpan.FromTicks(timeout), TimeSpan.FromTicks(timeout), TimeSpan.FromTicks(RestartDelayTicks), TimeSpan.FromTicks(timeout)) : null,
                PresenceInterval: TimeSpan.FromTicks(10)), this, Storage, leases, Peers, _scope, Status, Leadership,
                Presence, Channel);
            Run = Coordinator.RunAsync(Cancellation.Token);
        }
        public async ValueTask<IReadOnlyList<ActivationDatabase>> RestoreAsync(CancellationToken cancellation)
        {
            if (ConflictingRestore) throw new InvalidDataException("Canonical transition header differs.");
            if (await Storage.ReadAsync(Cluster.Genesis(1), cancellation) == null)
            {
                Db = await BTreeKeyValueDB.OpenAsync(new KeyValueDBOptions
                {
                    FileCollection = new LocalReplicatedCollection(Files), TransactionLogCapture = Capture,
                    Compression = new NoCompressionStrategy(), CompactorScheduler = null
                }, cancellation);
                if (SchemaAfterRestore) await Schema();
                if (!CoordinatesMain) return [];
                return [new("main", Db, Capture, Storage, new(Cluster.Genesis(1), 1), default,
                    id => $"{id}.trl")];
            }
            var inventory = await CanonicalTrlInventory.DiscoverAsync(Storage, new(Cluster.Genesis(1), 1), cancellation);
            Collection = new(Files, inventory);
            await Collection.InitializeAsync(cancellation);
            Db = await BTreeKeyValueDB.OpenAsync(new KeyValueDBOptions
            {
                FileCollection = Collection, TransactionLogCapture = Capture, Logger = this,
                Compression = new NoCompressionStrategy(), CompactorScheduler = null,
                TransactionLogSizeStrategy = SmallLogs ? new SmallTransactionLogs() : null
            }, cancellation);
            if (!CoordinatesMain) return [];
            // Until its first local transaction the restored cut is this node's complete local work.
            using (var read = Db.StartReadOnlyTransaction())
                lock (_progressLock) _progress = new(read.GetCommitUlong(), Db.ReplicationRestoredPosition.FileId,
                    Db.ReplicationRestoredPosition.Offset);
            if (SchemaAfterRestore) await Schema();
            return [new("main", Db, Capture, Storage, new(Cluster.Genesis(1), 1),
                Db.ReplicationRestoredPosition, id => $"{id}.trl")];
        }
        public LeaderCandidate CreateCandidate() => new("cluster", _name, $"{_name}-{++_session}", Generation,
            CoordinatesMain ? ["main"] : [], _name, $"secret-{_name}-{_session}");
        public LeaderTrlProgress? GetProgress(string database) { lock (_progressLock) return _progress; }
        public readonly List<string> RestartReasons = new();
        public void RequestRestart(string reason)
        {
            Restarts++;
            RestartReasons.Add(reason);
        }
        public ReplicationMaintenance? CreateMaintenance(ActivationDatabase database, CanonicalTrlPublisher publisher, LeaseAuthority authority) =>
            FailCheckpoint || Maintain ? new(Db!, Collection!, publisher, Storage, authority, _scope,
                TimeSpan.FromTicks(1000), TimeSpan.FromTicks(1000)) : null;

        public void RequestFatalRestart(string reason)
        {
            Assert.Null(Leases.Current);
            Assert.False(Status.Current.Ready);
            FatalRestarts++;
            FatalReason = reason;
        }
        public void ReportStatus(ReplicationNodeRole role) { }
        public void CompactionStart(ulong totalWaste) => Compactions++;
        public void KeyValueIndexCreated(uint id, long count, ulong size, TimeSpan elapsed, ulong beforeCompressionSize) => LocalKvis++;
        public void ReportTransactionLeak(IKeyValueDBTransaction transaction) { }
        public void CompactionCreatedPureValueFile(uint id, ulong size, uint count, ulong memory) { }
        public void TransactionLogCreated(uint id) { }
        public void FileMarkedForDelete(uint id) { }

        public void DatabaseRemoved(string database) => Removed.Add(database);
        public void SchemaDetached(string database) => Detached.Add(database);
        public ValueTask<ulong> CaptureInitializationCursorAsync(string database, CancellationToken cancellation)
        { Initializations++; return ValueTask.FromResult(InputEnd); }
        public async ValueTask PrepareSchemaAsync(ActivationDatabase database, LeaseAuthority authority, CancellationToken cancellation)
        {
            AwaitedFrom = null;
            if (SchemaOnActivation)
            {
                SchemaOnActivation = false;
                await Schema();
            }
            else if (Capture.Completed.FileId != 0)
            {
                using var read = Db!.StartReadOnlyTransaction();
                var end = Capture.Completed;
                lock (_progressLock) _progress = new(read.GetCommitUlong(), end.FileId, end.Offset);
            }
        }
        public async Task Schema(bool rollback = false)
        {
            using (var transaction = await Db!.StartWritingTransaction())
            {
                using var cursor = transaction.CreateCursor();
                cursor.CreateOrUpdateKeyValue([99], [9]);
                if (!rollback) transaction.Commit();
            }
            using var read = Db.StartReadOnlyTransaction();
            var end = Capture.Completed;
            lock (_progressLock) _progress = new(read.GetCommitUlong(), end.FileId, end.Offset);
        }
        public async Task Write(ulong id, byte value, int size = 1, byte? key = null)
        {
            using (var transaction = await Db!.StartWritingTransaction(id))
            {
                using var cursor = transaction.CreateCursor();
                cursor.CreateOrUpdateKeyValue([key ?? (byte)id], Enumerable.Repeat(value, size).ToArray());
                transaction.Commit();
            }
            var end = Capture.Completed;
            lock (_progressLock) _progress = new(id, end.FileId, end.Offset);
            Applied++;
        }
    }

    sealed class SmallTransactionLogs : ITransactionLogSizeStrategy
    {
        public TransactionLogSizeLimits GetLimits(uint fileId) => new(1024, 1536);
    }

    sealed class PeerTransport(Cluster cluster, string caller) : IReplicationPeerTransport
    {
        public int Reads, Polls;
        public long InlineBytes;
        public TaskCompletionSource? HoldReplies;
        bool LeadersForgotSchema => cluster.LeadersForgotSchema;
        public IDisposable Listen(string endpoint, Func<string, bool> authenticate,
            Func<ReplicationPeerIdentity, IReplicationPeerSession> accept) => cluster.Transport.Listen(endpoint, authenticate, accept);
        void Check(string endpoint, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            if (cluster.Isolated.Contains(caller) || cluster.Isolated.Contains(endpoint)) throw new IOException("Peer partition.");
        }
        public async ValueTask<IReplicationPeerSession> ConnectAsync(ReplicationPeerIdentity identity, CancellationToken cancellation)
        {
            Check(identity.Endpoint, cancellation);
            return new Session(this, identity.Endpoint, await cluster.Transport.ConnectAsync(identity, cancellation));
        }
        sealed class Session(PeerTransport owner, string endpoint, IReplicationPeerSession inner) : IReplicationPeerSession
        {
            public void Dispose() => inner.Dispose();
            public async ValueTask<ReplicationPeerPoll> PollAsync(IReadOnlyList<ReplicationPeerPollRequest> databases, long challenge,
                TimeSpan duration, int inlineBudget, CancellationToken cancellation)
            {
                owner.Check(endpoint, cancellation);
                owner.Polls++;
                var result = await inner.PollAsync(databases, challenge, duration, inlineBudget, cancellation).ConfigureAwait(false);
                owner.InlineBytes += result.Databases.Sum(d => d.Chunks?.Sum(c => (long)c.Bytes.Length) ?? 0);
                if (owner.HoldReplies != null) await owner.HoldReplies.Task.WaitAsync(cancellation).ConfigureAwait(false);
                owner.Check(endpoint, cancellation);
                if (owner.LeadersForgotSchema)
                    result = result with { Databases = [.. result.Databases.Select(d => d with { Schema = null })] };
                return result;
            }
            public ValueTask OfferHandoffAsync(PreparedHandoff offer, CancellationToken cancellation)
            { owner.Check(endpoint, cancellation); return inner.OfferHandoffAsync(offer, cancellation); }
            public ValueTask<ReplicationPresenceView> ExchangePresenceAsync(ReplicationPresenceRequest request,
                CancellationToken cancellation)
            { owner.Check(endpoint, cancellation); return inner.ExchangePresenceAsync(request, cancellation); }
            public async ValueTask<ReadOnlyMemory<byte>> SendApplicationAsync(string channel, ReadOnlyMemory<byte> request,
                CancellationToken cancellation)
            {
                owner.Check(endpoint, cancellation);
                var response = await inner.SendApplicationAsync(channel, request, cancellation).ConfigureAwait(false);
                owner.Check(endpoint, cancellation);
                return response;
            }
            public ILeaderTrlReader Reader(string database) => new ReaderProxy(owner, endpoint, inner.Reader(database));
        }
        sealed class ReaderProxy(PeerTransport owner, string endpoint, ILeaderTrlReader inner) : ILeaderTrlReader
        {
            public ValueTask<int> ReadAsync(uint fileId, ulong offset, Memory<byte> destination, CancellationToken cancellation)
            {
                owner.Check(endpoint, cancellation);
                owner.Reads++;
                return inner.ReadAsync(fileId, offset, destination, cancellation);
            }
        }
    }

    [Fact]
    public async Task ConflictingStartupHeaderRequestsRestartBeforeLeadership()
    {
        await using var cluster = await Cluster.Create();
        var node = new Host(cluster, "conflict") { ConflictingRestore = true };
        cluster.Nodes.Add(node);
        node.Start();
        await node.Run;
        Assert.Equal(1, node.Restarts);
        Assert.Equal(ReplicationNodeRole.RestartRequired, node.Coordinator.Role);
        Assert.False(node.Status.Current.Ready);
        Assert.Null(node.Db);
    }

    [Fact]
    public async Task DivergentCreateCollisionFencesTheLeaderAndRequestsRestart()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", smallLogs: true);
        cluster.Advance(20);
        cluster.Trls.BeforeEffect = write =>
        {
            if (write.ExpectedToken != null) return;
            var bytes = new byte[write.Length];
            write.Source.RandomRead(bytes, 0, false);
            bytes[^1] ^= 1;
            cluster.Trls.Blobs[write.Key] = new(new("split-brain", write.Length), bytes);
            cluster.Trls.BeforeEffect = null;
        };
        for (ulong id = 2; id < 12; id++) await leader.Write(id, (byte)id, 700);
        cluster.Advance(20);
        Assert.Equal(1, leader.Restarts);
        Assert.Equal(ReplicationNodeRole.RestartRequired, leader.Coordinator.Role);
        Assert.False(leader.Status.Current.Ready);
        Assert.Single(cluster.Trls.Blobs.Values, blob => blob.State.Token == "split-brain");
    }

    [Fact]
    public async Task CanonicalCutFollowsPublicationOnEveryRoleAndReleasesWaiters()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        var follower = cluster.Start("follower");
        cluster.Advance(20);
        var restored = Assert.Single(follower.Status.Current.Databases).Canonical;
        Assert.NotNull(restored); // The restored history is canonical.
        cluster.Trls.Inject = _ => Fault.DelayEffect;
        await leader.Write(2, 2);
        await follower.Write(2, 2);
        var leaderWait = leader.Status.WaitForCanonicalAsync("main", leader.Capture.Completed);
        var followerWait = follower.Status.WaitForCanonicalAsync("main", follower.Capture.Completed);
        cluster.Advance(10);
        // Compared but not yet published: a restart would not restore event 2.
        var following = Assert.Single(follower.Status.Current.Databases);
        Assert.Equal(follower.Capture.Completed, following.Compared!.Value.Position);
        Assert.Equal(restored, following.Canonical);
        Assert.False(leaderWait.IsCompleted || followerWait.IsCompleted);
        cluster.Trls.Inject = null;
        cluster.Trls.CompleteDelayed();
        cluster.Advance(30);
        await Task.WhenAll(leaderWait, followerWait).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(leader.Capture.Completed, Assert.Single(leader.Status.Current.Databases).Canonical);
        Assert.Equal(follower.Capture.Completed, Assert.Single(follower.Status.Current.Databases).Canonical);
        // A stopped node can no longer make more history canonical.
        var never = follower.Status.WaitForCanonicalAsync("main", new(follower.Capture.Completed.FileId + 1, 0));
        follower.Cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => follower.Run);
        await Assert.ThrowsAsync<InvalidOperationException>(() => never.WaitAsync(TimeSpan.FromSeconds(10)));
    }

    [Fact]
    public async Task StatusSeparatesLocalComparedAndPublishedCutsAndKeepsPriorSnapshotsImmutable()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        var follower = cluster.Start("follower");
        cluster.Advance(20);
        var previous = follower.Status.Current;
        Assert.True(previous.Ready);
        Assert.Equal(1ul, Assert.Single(previous.Databases).LocalCommitted?.EventId); // The restored cut.
        cluster.Trls.Inject = _ => Fault.DelayEffect;
        await leader.Write(2, 2);
        await follower.Write(2, 2);
        cluster.Advance(10);
        var following = Assert.Single(follower.Status.Current.Databases);
        Assert.True(follower.Status.Current.Ready);
        Assert.Equal(2ul, following.LocalCommitted!.Value.EventId);
        Assert.Equal(following.LocalCommitted, following.Compared);
        Assert.Null(following.Published); // Comparison says nothing about Blob durability.
        Assert.Equal(1ul, await cluster.RestoreEvent());
        Assert.Equal(1ul, Assert.Single(previous.Databases).LocalCommitted?.EventId); // Snapshots stay immutable.
        cluster.Trls.Inject = null;
        cluster.Trls.CompleteDelayed();
        cluster.Advance(30);
        var publishing = Assert.Single(leader.Status.Current.Databases);
        Assert.Equal(publishing.LocalCommitted!.Value.Position, publishing.Published);
        follower.Cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => follower.Run);
        Assert.False(follower.Status.Current.Ready);
        Assert.Equal(ReplicationNodeRole.Stopped, follower.Status.Current.Role);
    }

    [Fact]
    public async Task PresenceFollowsTheSelectedLeaderWithoutStorageAndSettlesAfterTakeover()
    {
        await using var cluster = await Cluster.Create();
        var a = cluster.Start("a");
        var b = cluster.Start("b");
        var c = cluster.Start("c");
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Leader, a.Coordinator.Role);
        a.Presence.Announce("A");
        b.Presence.Announce("B");
        c.Presence.Announce("C");
        var writes = cluster.Trls.Blobs.Count;
        cluster.Advance(60); // past the presence timeout (3 intervals + request timeout = 45 ticks) of the new leader
        var all = new Dictionary<string, string> { ["a"] = "A", ["b"] = "B", ["c"] = "C" };
        foreach (var node in new[] { a, b, c })
        {
            var view = node.Presence.Current;
            Assert.Equal(("a", false), (view.LeaderNodeId, view.Settling));
            Assert.Equal(all, view.Members);
        }
        Assert.Equal(writes, cluster.Trls.Blobs.Count); // presence never touches storage

        c.Presence.Announce(null); // withdrawal travels with the next step, not the next interval
        cluster.Advance(10);
        Assert.Equal(new Dictionary<string, string> { ["a"] = "A", ["b"] = "B" }, a.Presence.Current.Members);
        c.Presence.Announce("C");
        cluster.Advance(10);
        Assert.Equal(all, a.Presence.Current.Members);

        a.Paused = true; // the leader stops; a follower takes over and starts with an empty, settling view
        for (var i = 0; i < 40 && b.Coordinator.Role != ReplicationNodeRole.Leader &&
                        c.Coordinator.Role != ReplicationNodeRole.Leader; i++) cluster.Advance(5);
        var (leader, follower) = b.Coordinator.Role == ReplicationNodeRole.Leader ? (b, c) : (c, b);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        Assert.True(leader.Presence.Current.Settling);
        cluster.Advance(60);
        var expected = new Dictionary<string, string> { ["b"] = "B", ["c"] = "C" };
        foreach (var node in new[] { leader, follower })
        {
            var view = node.Presence.Current;
            Assert.Equal((leader == b ? "b" : "c", false), (view.LeaderNodeId, view.Settling));
            Assert.Equal(expected, view.Members);
        }

        var waiting = follower.Presence.RefreshAsync(); // needs an exchange, which the stopping node never makes
        follower.Cancellation.Cancel(); // a stopped node expires without withdrawing
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => follower.Run);
        // Stopped replication ends waiting refreshes at once (EventCluster withdraws on shutdown and would otherwise
        // wait its whole timeout), and later ones return the last view, settling.
        Assert.True((await waiting.WaitAsync(TimeSpan.FromSeconds(10))).Settling);
        Assert.True((await follower.Presence.RefreshAsync().WaitAsync(TimeSpan.FromSeconds(10))).Settling);
        cluster.Advance(60);
        Assert.Equal(new Dictionary<string, string> { [leader == b ? "b" : "c"] = leader == b ? "B" : "C" },
            leader.Presence.Current.Members);
        Assert.True(follower.Presence.Current.Settling);
    }

    [Fact]
    public async Task LeaderChannelServesOnlyTheActiveLeaderSession()
    {
        await using var cluster = await Cluster.Create();
        var a = cluster.Start("a", leaderChannel: true);
        var b = cluster.Start("b", leaderChannel: true);
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Leader, a.Coordinator.Role);
        foreach (var (node, name) in new[] { (a, "a"), (b, "b") })
            node.Channel!.Serve("who", (request, _) => ValueTask.FromResult<ReadOnlyMemory<byte>>(
                Encoding.UTF8.GetBytes(name + ":" + Encoding.UTF8.GetString(request.Span))));
        async Task<string> Send(Host from, string text) => Encoding.UTF8.GetString(
            (await from.Channel!.SendAsync("who", Encoding.UTF8.GetBytes(text))).Span);
        Assert.Equal("a:b", await Send(b, "b"));
        Assert.Equal("a:a", await Send(a, "a")); // the leader serves itself without the peer transport
        await Assert.ThrowsAsync<IOException>(() => b.Channel!.SendAsync("unknown", new byte[] { 1 }).AsTask());
        a.Channel!.Serve("fails", (_, _) => throw new InvalidOperationException("handler bug"));
        Assert.IsType<InvalidOperationException>(
            (await Assert.ThrowsAsync<IOException>(() => a.Channel.SendAsync("fails", new byte[] { 1 }).AsTask())).InnerException);

        // A request held by the leader ends with the leader session, never with a late result.
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        a.Channel.Serve("hold", async (_, cancellation) =>
        {
            entered.SetResult();
            await Task.Delay(Timeout.Infinite, cancellation);
            return new byte[] { 1 };
        });
        var held = b.Channel!.SendAsync("hold", new byte[] { 1 }).AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
        cluster.WithoutContext(a.Cancellation.Cancel);
        await Assert.ThrowsAsync<IOException>(() => held.WaitAsync(TimeSpan.FromSeconds(10)));
        cluster.Advance(10); // The stopping leader waits out its grants.
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => a.Run);

        for (var i = 0; i < 40 && b.Coordinator.Role != ReplicationNodeRole.Leader; i++) cluster.Advance(5);
        Assert.Equal(ReplicationNodeRole.Leader, b.Coordinator.Role);
        Assert.Equal("b:b", await Send(b, "b"));
    }

    [Fact]
    public async Task ApplicationDataSurvivesRealNodeTakeoverWithoutChangingTrlComparison()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        var follower = cluster.Start("follower");
        cluster.Advance(10);
        var leaderData = new ReplicationApplicationData(leader.Storage, "cluster", leader.Leases,
            leader.Coordinator.ApplicationDataLeadership);
        var followerData = new ReplicationApplicationData(follower.Storage, "cluster", follower.Leases,
            follower.Coordinator.ApplicationDataLeadership);
        Assert.Equal(LeaderWriteOutcome.Rejected,
            await followerData.TryWriteAsync(await followerData.ReadAsync(), JsonValue.Create("follower")));
        var term = JsonNode.Parse(cluster.Record.Json)!["term"]!.GetValue<ulong>();
        Assert.Equal(LeaderWriteOutcome.Applied,
            await leaderData.TryWriteAsync(await leaderData.ReadAsync(), JsonValue.Create("retained")));
        Assert.Equal(term, JsonNode.Parse(cluster.Record.Json)!["term"]!.GetValue<ulong>());
        await leader.Write(2, 2);
        await follower.Write(2, 2);
        cluster.Advance(20);
        Assert.Equal(follower.Capture.Completed, follower.Capture.Acknowledged);
        leader.Paused = true;
        cluster.Advance(140);
        Assert.Equal(ReplicationNodeRole.Leader, follower.Coordinator.Role);
        Assert.Equal("retained", (await followerData.ReadAsync()).Value!.GetValue<string>());
        Assert.Equal(LeaderWriteOutcome.Rejected,
            await leaderData.TryWriteAsync(await leaderData.ReadAsync(), JsonValue.Create("expired")));
        Assert.Equal(LeaderWriteOutcome.Applied,
            await followerData.TryWriteAsync(await followerData.ReadAsync(), JsonValue.Create("replacement")));
        Assert.Equal(2ul, await cluster.RestoreEvent());
        Assert.Equal(0, follower.Restarts);
    }

    [Fact]
    public async Task ScheduledLocalCompactionContinuesOnFollowersAndDuringPublicationFailure()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", compactionTicks: 10);
        var follower = cluster.Start("follower", compactionTicks: 10);
        leader.Storage.HoldWrites = new();
        await leader.Write(2, 2);
        await follower.Write(2, 2);
        cluster.Advance(100);
        Assert.True(leader.Compactions >= 5);
        Assert.True(follower.Compactions >= 5);
        Assert.Equal(0, leader.LocalKvis);
        Assert.Equal(0, follower.LocalKvis);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        Assert.Equal(1ul, await cluster.RestoreEvent());
        await follower.Write(3, 3);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoppedLeaderReleasesTheLeaseOnceItsGrantsRanOutOrElseItExpires(bool failRelease)
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        cluster.Advance(10);
        var follower = cluster.Start("follower");
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        foreach (var node in cluster.Nodes) await node.Write(2, 2);
        cluster.Advance(20);
        Assert.Equal(2ul, await cluster.RestoreEvent());
        leader.Storage.FailRelease = failRelease;

        cluster.WithoutContext(leader.Cancellation.Cancel);
        Assert.Null(leader.Leases.Current); // Fenced at once; only the lease itself waits for the grants.
        Assert.False(leader.Run.IsCompleted);
        Assert.Equal(0, leader.Storage.Releases);
        cluster.Advance(10); // ConfirmationDuration
        Assert.True(leader.Run.IsCanceled);
        Assert.Equal(1, leader.Storage.Releases);
        cluster.Advance(20);
        Assert.Equal(failRelease ? ReplicationNodeRole.Follower : ReplicationNodeRole.Leader, follower.Coordinator.Role);
        cluster.Advance(100); // Longer than the lease.
        Assert.Equal(ReplicationNodeRole.Leader, follower.Coordinator.Role);
        await follower.Write(3, 3);
        cluster.Advance(10);
        Assert.Equal(3ul, await cluster.RestoreEvent());
        Assert.Equal(0, follower.Restarts);
        Assert.Equal(1, leader.Storage.Releases);
    }

    [Fact]
    public async Task StoppedLeaderReleasesTheLeaseOnlyAfterItsLastWriteEnded()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        cluster.Advance(10);
        leader.Storage.IgnoreWriteCancellation = true;
        leader.Storage.HoldWrites = new();
        await leader.Write(2, 2);
        cluster.Advance(10);
        cluster.WithoutContext(leader.Cancellation.Cancel);
        cluster.Advance(50);
        Assert.False(leader.Run.IsCompleted);
        Assert.Equal(0, leader.Storage.Releases);
        cluster.WithoutContext(() => leader.Storage.HoldWrites.TrySetResult());
        cluster.Advance(1);
        Assert.True(leader.Run.IsCompleted);
        Assert.Equal(1, leader.Storage.Releases);
    }

    [Fact]
    public async Task FollowerAndRestartingLeaderReleaseNoLease()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        cluster.Advance(10);
        var follower = cluster.Start("follower");
        cluster.Advance(20);
        cluster.WithoutContext(follower.Cancellation.Cancel);
        Assert.True(follower.Run.IsCompleted);
        Assert.Equal(0, follower.Storage.Releases);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);

        cluster.Record = new((int.Parse(cluster.Record.Token) + 1).ToString(), "broken");
        leader.Storage.Unavailable = true; // Loses its lease, then finds a record it cannot read.
        cluster.Advance(120);
        leader.Storage.Unavailable = false;
        cluster.Advance(20);
        Assert.Equal(1, leader.Restarts);
        Assert.True(leader.Run.IsCompleted);
        Assert.Equal(0, leader.Storage.Releases);
    }

    [Fact]
    public async Task HighestGenerationAsksForTheLeaseByItselfAndReceivesItWithoutWaitingForExpiry()
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Leader, old.Coordinator.Role);
        var next = cluster.Start("next", generation: 2);
        var newest = cluster.Start("newest", generation: 3);
        newest.SchemaOnActivation = true;
        cluster.Advance(60); // no PreparedUpgrade and no local schema: a higher generation offers a handoff itself
        Assert.Null(old.Coordinator.ApplicationDataLeadership());
        Assert.Equal(1, old.Storage.Transfers);
        Assert.Equal(ReplicationNodeRole.Leader, newest.Coordinator.Role);
        Assert.Equal(3ul, JsonNode.Parse(cluster.Record.Json)!["applicationGeneration"]!.GetValue<ulong>());
        Assert.NotEqual(ReplicationNodeRole.Leader, old.Coordinator.Role);
        Assert.NotEqual(ReplicationNodeRole.Leader, next.Coordinator.Role);
        Assert.Equal(new[] { "main" }, old.Detached);
        Assert.Equal(new[] { "main" }, next.Detached);
        Assert.Equal(1ul, await cluster.RestoreEvent());
        await old.Write(2, 2);
        Assert.Equal(1, old.Applied);
        Assert.All(cluster.Nodes, n => Assert.Equal(0, n.Restarts));
    }

    /// <summary>The leader gives its authority up before the request, and its lease maintenance notices that meanwhile. It must
    /// not cancel the request: the lease would then have to expire before anybody could lead.</summary>
    [Theory]
    [InlineData(0)]
    [InlineData(5)]
    [InlineData(10)]
    [InlineData(15)]
    public async Task TransferThatOutlastsALeaseMaintenanceRoundStillHandsTheLeaseOver(long phase)
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20 + phase);
        old.Storage.TransferDelayTicks = 12; // Maintenance runs every 20 ticks, RequestTimeout is 15.
        var next = cluster.Start("next", generation: 2);
        next.SchemaOnActivation = true;
        cluster.Advance(80); // Less than the lease's 100 ticks.
        Assert.Equal(1, old.Storage.Transfers);
        Assert.Equal(ReplicationNodeRole.Leader, next.Coordinator.Role);
    }

    [Fact]
    public async Task HostPreparedUpgradeIsOfferedWhenSetBeforeTheNodeConnects()
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20);
        cluster.Isolated.Add("next");
        var next = cluster.Start("next", generation: 2);
        next.PreparedUpgrade = new(2, "10000000-0000-0000-0000-000000000002");
        next.SchemaOnActivation = true;
        cluster.Advance(20);
        Assert.Equal(0, old.Storage.Transfers);
        cluster.Isolated.Clear();
        cluster.Advance(60);
        Assert.Equal(1, old.Storage.Transfers);
        Assert.Equal(ReplicationNodeRole.Leader, next.Coordinator.Role);
        Assert.Equal(0, next.Restarts);
    }

    [Fact]
    public async Task WaitingHigherGenerationTakesOverAndRestoresThePublishedHistoryItLags()
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20);
        await old.Write(2, 2);
        cluster.Advance(20);
        cluster.Isolated.Add("next");
        var next = cluster.Start("next", generation: 2); // restored at 2; its application cannot execute without its schema
        await old.Write(3, 3);
        cluster.Advance(20);
        Assert.Equal(3ul, await cluster.RestoreEvent());
        Assert.Equal(0, old.Storage.Transfers);
        cluster.Isolated.Clear();
        cluster.Advance(60);
        Assert.Equal(1, old.Storage.Transfers);
        Assert.Equal(2ul, JsonNode.Parse(cluster.Record.Json)!["applicationGeneration"]!.GetValue<ulong>());
        Assert.Equal(1, next.Restarts); // no activation deadline needed: it restores instead of waiting to execute
        Assert.Contains("took over from an older generation", Assert.Single(next.RestartReasons));
        Assert.Equal(0, next.FatalRestarts);
        Assert.NotEqual(ReplicationNodeRole.Leader, old.Coordinator.Role);

        // The restarted process restores the frozen history, leads after the lease expires and publishes its schema.
        var restarted = cluster.Start("restarted", generation: 2);
        restarted.SchemaOnActivation = true;
        for (var i = 0; i < 40 && restarted.Coordinator.Role != ReplicationNodeRole.Leader; i++) cluster.Advance(5);
        Assert.Equal(ReplicationNodeRole.Leader, restarted.Coordinator.Role);
        Assert.Equal(0, restarted.Restarts);
        Assert.Equal(0, restarted.Applied);
        cluster.Advance(40);
        Assert.Equal(new[] { "main" }, old.Detached);
        Assert.Equal(3ul, await cluster.RestoreEvent());
        await restarted.Write(4, 4);
        cluster.Advance(20);
        Assert.Equal(4ul, await cluster.RestoreEvent());
    }

    [Fact]
    public async Task NodesOfANewGenerationRestoredBeforeItsSchemaRestartOnceTheLeaderPublishedIt()
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20);
        cluster.Isolated.Add("next");
        var next = cluster.Start("next", generation: 2);
        await old.Write(2, 2);
        cluster.Advance(20);
        cluster.Isolated.Clear();
        cluster.Advance(60);
        Assert.Equal(1, next.Restarts); // it selected generation 2 and restarts to restore event 2
        Assert.Equal(2ul, JsonNode.Parse(cluster.Record.Json)!["applicationGeneration"]!.GetValue<ulong>());

        // Before it is back, the other nodes are replaced too and restore a history without the new schema.
        cluster.WithoutContext(old.Cancellation.Cancel);
        var first = cluster.Start("first", generation: 2);
        var second = cluster.Start("second", generation: 2);
        first.SchemaOnActivation = second.SchemaOnActivation = true;
        for (var i = 0; i < 40 && cluster.Nodes.All(n => n.Coordinator.Role != ReplicationNodeRole.Leader); i++) cluster.Advance(5);
        var leader = Assert.Single(cluster.Nodes, n => n.Coordinator.Role == ReplicationNodeRole.Leader);
        var waiting = leader == first ? second : first;
        cluster.Advance(60);
        Assert.Equal(0, leader.Restarts);
        Assert.Equal(1, waiting.Restarts);
        Assert.Equal(0, waiting.Applied);

        var restarted = cluster.Start("restarted", generation: 2);
        cluster.Advance(40);
        Assert.Empty(restarted.Detached); // it restored the schema
        Assert.True(restarted.Status.Current.Ready);
        await leader.Write(3, 3);
        await restarted.Write(3, 3);
        cluster.Advance(40);
        Assert.Equal(3ul, Assert.Single(restarted.Status.Current.Databases).Compared?.EventId);
        Assert.Equal(0, restarted.Restarts);
    }

    [Fact]
    public async Task LeaseWinnerWaitingForTheSchemaOfItsGenerationRestoresThePublishedHistoryItLags()
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20);
        cluster.Isolated.UnionWith(["first", "second"]);
        var first = cluster.Start("first", generation: 2, awaitingSchemaFrom: 1);
        var second = cluster.Start("second", generation: 2, awaitingSchemaFrom: 1);
        cluster.Advance(20);
        await old.Write(2, 2);
        cluster.Advance(20);
        Assert.Equal(2ul, await cluster.RestoreEvent());
        cluster.Isolated.Clear();
        // One of them takes over from the older generation and restarts. The other then wins the lease from a leader
        // of its own generation, which published no schema, so it cannot execute event 2 either.
        cluster.Advance(300);
        Assert.Equal(1, first.Restarts);
        Assert.Equal(1, second.Restarts);
        Assert.Single(first.RestartReasons.Concat(second.RestartReasons), r => r.Contains("took over from an older generation"));
        Assert.Single(first.RestartReasons.Concat(second.RestartReasons), r => r.Contains("waits for its schema"));

        var restarted = cluster.Start("restarted", generation: 2, awaitingSchemaFrom: 1);
        restarted.SchemaOnActivation = true;
        for (var i = 0; i < 40 && restarted.Coordinator.Role != ReplicationNodeRole.Leader; i++) cluster.Advance(5);
        Assert.Equal(ReplicationNodeRole.Leader, restarted.Coordinator.Role);
        Assert.Equal(0, restarted.Restarts);
        Assert.Equal(2ul, await cluster.RestoreEvent());
    }

    [Fact]
    public async Task NodeWaitingForTheSchemaRestoresItFromALeaderThatCannotAnnounceIt()
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20);
        cluster.Isolated.UnionWith(["waiting", "differs"]);
        var waiting = cluster.Start("waiting", generation: 2, awaitingSchemaFrom: 1);
        // Its history holds its own generation, but not its relations: another restore would not bring them.
        var differs = cluster.Start("differs", generation: 2, awaitingSchemaFrom: 2);
        var leader = cluster.Start("leader", generation: 2, awaitingSchemaFrom: 1);
        leader.SchemaOnActivation = true;
        cluster.Advance(60);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        Assert.Equal(new[] { "main" }, old.Detached);
        cluster.LeadersForgotSchema = true;
        cluster.Isolated.Clear();
        cluster.Advance(60);
        Assert.Equal(1, waiting.Restarts);
        Assert.Contains("already published the schema", Assert.Single(waiting.RestartReasons));
        Assert.Equal(0, differs.Restarts);

        var restarted = cluster.Start("restarted", generation: 2);
        cluster.Advance(40);
        Assert.Equal(0, restarted.Restarts);
        Assert.True(restarted.Status.Current.Ready);
    }

    [Fact]
    public async Task HigherGenerationRestoresASchemaItsOlderLeaderPublishedAndThenTakesOver()
    {
        await using var cluster = await Cluster.Create();
        var current = cluster.Start("current", generation: 2);
        cluster.Advance(20);
        cluster.Isolated.Add("newest");
        var newest = cluster.Start("newest", generation: 3, awaitingSchemaFrom: 1);
        cluster.Advance(20);
        await current.Schema();
        cluster.Advance(20);
        cluster.Isolated.Clear();
        cluster.Advance(40);
        Assert.Equal(1, newest.Restarts);
        Assert.Equal(0, current.Storage.Transfers);

        var restarted = cluster.Start("restarted", generation: 3, awaitingSchemaFrom: 2);
        restarted.SchemaOnActivation = true;
        cluster.Advance(60);
        Assert.Equal(1, current.Storage.Transfers);
        Assert.Equal(ReplicationNodeRole.Leader, restarted.Coordinator.Role);
        Assert.Equal(0, restarted.Restarts);
    }

    [Fact]
    public async Task OlderGenerationNeverAsksForTheLeaseOfANewerLeader()
    {
        await using var cluster = await Cluster.Create();
        var current = cluster.Start("current", generation: 2);
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Leader, current.Coordinator.Role);
        var old = cluster.Start("old");
        var peer = cluster.Start("peer", generation: 2);
        cluster.Advance(60);
        Assert.Equal(0, current.Storage.Transfers);
        Assert.Equal(ReplicationNodeRole.Leader, current.Coordinator.Role);
        Assert.All(cluster.Nodes, n => Assert.Equal(0, n.Restarts));
    }

    [Fact]
    public async Task UpgradeAddingDatabaseHandsOffFromOlderLeaderThatDoesNotKnowIt()
    {
        await using var cluster = new Cluster();
        cluster.Record = new("1", """
            {"format":1,"clusterId":"cluster","term":1,"revision":1,"applicationGeneration":1,
             "databaseNames":[],"sessionId":"seed","peerEndpoint":"seed","apiKey":"seed"}
            """);
        var old = cluster.Start("old", coordinatesMain: false);
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Leader, old.Coordinator.Role);
        var next = cluster.Start("next", generation: 2);
        next.PreparedUpgrade = new(2, "10000000-0000-0000-0000-000000000002");
        cluster.Advance(60);
        Assert.Equal(1, old.Storage.Transfers);
        Assert.Equal(ReplicationNodeRole.Leader, next.Coordinator.Role);
        Assert.Equal(1, next.Initializations);
        Assert.Equal(0, next.Restarts);
        Assert.Equal(2ul, JsonNode.Parse(cluster.Record.Json)!["applicationGeneration"]!.GetValue<ulong>());
    }

    [Theory]
    [InlineData(0ul)]
    [InlineData(42ul)]
    public async Task NewDatabaseInitializesOnlyOnLeaderAndLostPublicationKeepsCapturedCursor(ulong inputEnd)
    {
        await using var cluster = new Cluster();
        cluster.Trls.Inject = _ => Fault.DelayEffect;
        var leader = cluster.Start("leader", inputEnd: inputEnd);
        var follower = cluster.Start("follower");
        cluster.Advance(30);
        Assert.Equal(1, leader.Initializations);
        Assert.Equal(0, follower.Initializations);
        Assert.Equal(default, follower.Capture.Completed);
        Assert.Equal(ReplicationNodeRole.Activating, leader.Coordinator.Role);
        leader.InputEnd = 99;
        cluster.Trls.CompleteDelayed();
        cluster.Trls.Inject = null;
        cluster.Advance(30);
        Assert.Equal(inputEnd, await cluster.RestoreEvent());
        Assert.Equal(1, leader.Initializations);
        Assert.Equal(1, follower.Restarts);
        var restored = cluster.Start("restored");
        Assert.Equal(0, restored.Initializations);
        using var read = restored.Db!.StartReadOnlyTransaction();
        Assert.Equal(inputEnd, read.GetCommitUlong());
    }

    [Fact]
    public async Task LeaderThatInitializedDatabaseFollowsAfterLosingLeaseWithoutRestart()
    {
        await using var cluster = new Cluster();
        var old = cluster.Start("old");
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Leader, old.Coordinator.Role);
        Assert.Equal(1, old.Initializations);
        await old.Write(43, 3);
        cluster.Advance(20);
        Assert.Equal(43ul, await cluster.RestoreEvent());
        var next = cluster.Start("next");
        cluster.Advance(20);
        old.Storage.Unavailable = true;
        cluster.Isolated.Add("old");
        cluster.Advance(140);
        Assert.Equal(ReplicationNodeRole.Leader, next.Coordinator.Role);
        old.Storage.Unavailable = false;
        cluster.Isolated.Clear();
        cluster.Advance(30);
        await next.Write(44, 4);
        await old.Write(44, 4);
        cluster.Advance(30);
        Assert.Equal(0, old.Restarts);
        Assert.Equal(ReplicationNodeRole.Follower, old.Coordinator.Role);
        Assert.Equal(44ul, Assert.Single(old.Status.Current.Databases).Compared?.EventId);
        Assert.Equal(old.Capture.Completed, old.Capture.Acknowledged);
        Assert.True(old.Status.Current.Ready);
    }

    [Fact]
    public async Task UnpublishedInitializationCanBeRecreatedAtNewInputEndAfterLeaderLoss()
    {
        await using var cluster = new Cluster();
        cluster.Trls.Inject = _ => Fault.DelayEffect;
        var old = cluster.Start("old");
        var next = cluster.Start("next");
        next.InputEnd = 99;
        old.Storage.Unavailable = true;
        cluster.Trls.Inject = null;
        cluster.Advance(140);
        Assert.Equal(ReplicationNodeRole.Leader, next.Coordinator.Role);
        Assert.Equal(1, next.Initializations);
        Assert.Equal(99ul, await cluster.RestoreEvent());
        cluster.Trls.CompleteDelayed();
        Assert.Equal(99ul, await cluster.RestoreEvent());
    }

    [Fact]
    public async Task DelayedPredecessorGenesisConflictsWithActivationAndRestartsWithoutAWatchdog()
    {
        await using var cluster = new Cluster();
        cluster.Trls.Inject = _ => Fault.DelayEffect;
        var old = cluster.Start("old", inputEnd: 42);
        Assert.NotEmpty(cluster.Trls.Delayed);
        old.Storage.Unavailable = true;
        var next = cluster.Start("next", inputEnd: 99);
        cluster.Trls.Inject = null;
        LeaseAuthority? conflicted = null;
        cluster.Trls.BeforeEffect = write =>
        {
            // The old genesis arrives after the new leader verified an empty root, immediately before its CAS.
            cluster.Trls.BeforeEffect = null;
            conflicted = next.Leases.Current;
            cluster.Trls.CompleteDelayed();
        };
        cluster.Advance(140);
        Assert.NotNull(conflicted);
        Assert.True(conflicted.IsFenced);
        Assert.Null(next.Leases.Current);
        Assert.Equal(ReplicationNodeRole.RestartRequired, next.Coordinator.Role);
        Assert.Equal(1, next.Restarts);
        Assert.Equal(0, next.FatalRestarts); // No progress watchdog is configured.
        Assert.False(next.Status.Current.Ready);
        Assert.True(next.Run.IsCompletedSuccessfully);
        Assert.Equal(42ul, await cluster.RestoreEvent());
        var attempts = cluster.Trls.Requests.Count;
        var renewals = next.Storage.Renews;
        cluster.Advance(200);
        Assert.Equal(attempts, cluster.Trls.Requests.Count);
        Assert.Equal(renewals, next.Storage.Renews);
        var restored = cluster.Start("restored");
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Leader, restored.Coordinator.Role);
        Assert.Equal(0, restored.Initializations);
        using var read = restored.Db!.StartReadOnlyTransaction();
        Assert.Equal(42ul, read.GetCommitUlong());
    }

    [Fact]
    public async Task FollowerRestoredAfterPublishedSchemaTreatsItAsDuplicate()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        await leader.Schema();
        await leader.Write(2, 2);
        cluster.Advance(20);
        var follower = cluster.Start("follower");
        cluster.Advance(20);
        await leader.Write(3, 3);
        await follower.Write(3, 3);
        cluster.Advance(20);
        Assert.Empty(follower.Detached);
        Assert.Equal(0, follower.Restarts);
        Assert.Equal(3ul, Assert.Single(follower.Status.Current.Databases).Compared?.EventId);
    }

    [Fact]
    public async Task FollowerWritingSchemaDetachesAndRestartsOnlyAfterTheLeaderStoredOne()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        cluster.Advance(20);
        await leader.Write(2, 2);
        cluster.Advance(20);
        var follower = cluster.Start("follower");
        cluster.Advance(20);
        Assert.Empty(follower.Detached);

        await follower.Schema(rollback: true); // nothing was committed: still following
        cluster.Advance(10);
        Assert.Empty(follower.Detached);

        await follower.Schema();
        cluster.Advance(10);
        Assert.Equal(new[] { "main" }, follower.Detached);
        Assert.False(follower.Status.Current.Ready);
        var attempts = follower.Storage.Acquires;
        await follower.Write(3, 9); // local work goes on, and differs from the leader's without any restart
        await leader.Write(3, 3);
        cluster.Advance(30);
        Assert.Equal(0, follower.Restarts);
        Assert.Equal(attempts, follower.Storage.Acquires); // it never contends with this history

        await leader.Schema();
        cluster.Advance(30);
        Assert.Equal(1, follower.Restarts);
    }

    [Fact]
    public async Task HigherGenerationWritingSchemaTakesOverAndPublishesItAfterRestart()
    {
        await using var cluster = await Cluster.Create();
        var old = cluster.Start("old");
        cluster.Advance(20);
        await old.Write(2, 2);
        cluster.Advance(20);
        // The schema is written before it knows the leader, as an application initializing at startup does.
        var next = cluster.Start("next", generation: 2, schemaAfterRestore: true);
        cluster.Advance(60);
        Assert.Equal(1, old.Storage.Transfers);
        Assert.NotEqual(ReplicationNodeRole.Leader, old.Coordinator.Role);
        Assert.Equal(1, next.Restarts);
        Assert.Contains("leads its generation", Assert.Single(next.RestartReasons));
        Assert.Equal(2ul, JsonNode.Parse(cluster.Record.Json)!["applicationGeneration"]!.GetValue<ulong>());

        // The restarted process restores the frozen history; nobody answers, so its schema write stays eligible.
        var restarted = cluster.Start("restarted", generation: 2, schemaAfterRestore: true);
        for (var i = 0; i < 40 && restarted.Coordinator.Role != ReplicationNodeRole.Leader; i++) cluster.Advance(5);
        Assert.Equal(ReplicationNodeRole.Leader, restarted.Coordinator.Role);
        Assert.Empty(restarted.Detached);
        cluster.Advance(40); // the old node reconnects and sees the published schema
        Assert.Equal(new[] { "main" }, old.Detached);
    }

    [Fact]
    public async Task SchemaWrittenBeforeAnyLeaderIsKnownCanStillLead()
    {
        await using var cluster = new Cluster(); // nothing published: a new cluster
        var node = cluster.Start("node", schemaAfterRestore: true); // on a new cluster every node may do this
        cluster.Advance(40);
        Assert.Equal(ReplicationNodeRole.Leader, node.Coordinator.Role);
        Assert.Empty(node.Detached);
        Assert.Equal(0, node.Restarts);
        Assert.Equal(1, node.Initializations); // the schema written first does not lose the input cursor
        Assert.Equal(42ul, await cluster.RestoreEvent());
    }

    [Fact]
    public async Task CoalescedSchemaDetachesLaggingFollowerAndNeverPromotesItsLocalWork()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", generation: 2);
        var follower = cluster.Start("follower"); // an older build: it keeps its own structure
        await leader.Write(2, 2);
        await leader.Schema();
        await leader.Write(3, 3);
        cluster.Advance(20);
        Assert.Equal(new[] { "main" }, follower.Detached);
        Assert.False(follower.Status.Current.Ready);
        Assert.True(Assert.Single(follower.Status.Current.Databases).Detached);
        Assert.Equal(0, follower.Restarts);
        await follower.Write(2, 9);
        cluster.Isolated.Add("follower");
        cluster.Advance(30);
        // Detached history is never compared or published again; local compaction may drop its TRLs.
        Assert.Equal(follower.Capture.Completed, follower.Capture.Acknowledged);
        cluster.Isolated.Clear();
        cluster.Advance(30);
        Assert.Single(follower.Detached);
        Assert.Equal(0, follower.Restarts);
        var attempts = follower.Storage.Acquires;
        leader.Paused = true;
        follower.Paused = true;
        cluster.Advance(TimeSpan.FromMinutes(15).Ticks + 100);
        follower.Paused = false;
        cluster.Advance(10);
        Assert.Equal(1, follower.Restarts);
        Assert.Equal(attempts, follower.Storage.Acquires);
        await follower.Write(3, 9);
        Assert.Equal(2, follower.Applied);
    }

    [Fact]
    public async Task OlderGenerationFollowsButNeverContendsEvenAfterNewLeaderDisappears()
    {
        await using var cluster = await Cluster.Create();
        var current = cluster.Start("current", generation: 2);
        var older = cluster.Start("older");
        await current.Write(2, 2);
        await older.Write(2, 2);
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Leader, current.Coordinator.Role);
        Assert.Equal(older.Capture.Completed, older.Capture.Acknowledged);
        Assert.Equal(0, older.Storage.Acquires);
        current.Storage.Unavailable = true;
        cluster.Isolated.Add("current");
        cluster.Advance(300);
        Assert.Equal(0, older.Storage.Acquires);
        Assert.Equal(ReplicationNodeRole.Follower, older.Coordinator.Role);
        await older.Write(3, 3);
        Assert.Equal(2, older.Applied);
        Assert.Equal(0, older.Restarts);
    }

    [Fact]
    public async Task RemovedDatabaseContinuesLocallyWithoutPeerReadsOrElection()
    {
        await using var cluster = await Cluster.Create();
        var current = cluster.Start("current", generation: 2, coordinatesMain: false);
        var older = cluster.Start("older");
        cluster.Advance(300);
        Assert.Equal(ReplicationNodeRole.Leader, current.Coordinator.Role);
        Assert.Equal(new[] { "main" }, older.Removed);
        Assert.Equal(0, older.Storage.Acquires);
        Assert.Equal(0, older.Peers.Reads);
        await older.Write(2, 9);
        Assert.Equal(1, older.Applied);
        cluster.Advance(10);
        Assert.Equal(older.Capture.Completed, older.Capture.Acknowledged); // Nothing retains removed history.
        Assert.Equal(1ul, await cluster.RestoreEvent());
        Assert.Equal(0, older.Restarts);
        Assert.False(older.Run.IsCompleted);
    }

    [Fact]
    public async Task RunningOldGenerationLosesEligibilityWhenItDiscoversUpgrade()
    {
        await using var cluster = await Cluster.Create();
        var older = cluster.Start("older");
        cluster.Advance(10);
        Assert.Equal(ReplicationNodeRole.Leader, older.Coordinator.Role);
        older.Storage.Unavailable = true;
        cluster.Isolated.Add("older");
        var current = cluster.Start("current", generation: 2);
        cluster.Advance(140);
        Assert.Equal(ReplicationNodeRole.Leader, current.Coordinator.Role);
        older.Storage.Unavailable = false;
        cluster.Isolated.Clear();
        cluster.Advance(30);
        await current.Write(2, 2);
        await older.Write(2, 2);
        cluster.Advance(30);
        Assert.Equal(older.Capture.Completed, older.Capture.Acknowledged);
        var attempts = older.Storage.Acquires;
        current.Storage.Unavailable = true;
        cluster.Isolated.Add("current");
        cluster.Advance(300);
        Assert.Equal(attempts, older.Storage.Acquires);
        Assert.Equal(0, older.Restarts);
        Assert.False(older.Run.IsCompleted);
    }

    [Fact]
    public async Task LaggingFollowerUnderContinuousLoadComparesItsLocalPrefixAndReceivesEachByteOnce()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        var follower = cluster.Start("follower");
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        var acknowledged = follower.Capture.Acknowledged;
        var inline = follower.Peers.InlineBytes;
        for (ulong id = 2; id <= 20; id++)
        {
            await leader.Write(id, (byte)id, size: 1000);
            if (id > 2) await follower.Write(id - 1, (byte)(id - 1), size: 1000); // Always one event behind.
            cluster.Advance(10);
        }
        // The local prefix the leader's cut covers is compared although the leader is always ahead.
        var compared = follower.Status.Current.Databases[0].Compared!.Value;
        Assert.Equal((19ul, follower.Capture.Completed), (compared.EventId, compared.Position));
        Assert.True(follower.Capture.Acknowledged > acknowledged); // Canonical base and local retention advance.
        // One TRL file holds the whole run, so its length bounds the bytes a follower may receive once.
        Assert.Equal(follower.Capture.Completed.FileId, leader.Capture.Completed.FileId);
        Assert.InRange(follower.Peers.InlineBytes - inline, 1, leader.Capture.Completed.Offset); // Never resent.
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CaughtUpFollowerComparesInlinePollBytesWithoutRangeReads(bool smallLogs)
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", smallLogs: smallLogs);
        var follower = cluster.Start("follower", smallLogs: smallLogs);
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        var files = follower.Capture.Completed.FileId;
        for (ulong id = 2; id <= 5; id++)
        {
            foreach (var node in cluster.Nodes) await node.Write(id, (byte)id, size: smallLogs ? 500 : 2000);
            cluster.Advance(10);
            Assert.Equal(follower.Capture.Completed, follower.Status.Current.Databases[0].Compared!.Value.Position);
        }
        if (smallLogs) Assert.True(follower.Capture.Completed.FileId > files); // Rotations were crossed inline.
        Assert.Equal(0, follower.Peers.Reads); // Inline file switches also answer each end-of-file check.
    }

    [Fact]
    public async Task FollowerSendsOnePollPerStepForProgressAndGrant()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        var follower = cluster.Start("follower");
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        Assert.Equal(ReplicationNodeRole.Follower, follower.Coordinator.Role);
        var polls = follower.Peers.Polls;
        cluster.Advance(100); // Ten poll intervals.
        Assert.InRange(follower.Peers.Polls - polls, 9, 11);
        Assert.True(follower.Status.Current.Ready);
    }

    [Fact]
    public async Task ThreeNodesRestoreFollowAndFailOverAutomaticallyWithDelayedOldPublication()
    {
        await using var cluster = await Cluster.Create();
        var first = cluster.Start("first");
        var second = cluster.Start("second");
        var third = cluster.Start("third");
        cluster.Advance(10);
        Assert.Equal(ReplicationNodeRole.Leader, first.Coordinator.Role);
        var oldTerm = JsonNode.Parse(cluster.Record.Json)!["term"]!.GetValue<ulong>();
        var oldToken = cluster.Trls.Blobs[Cluster.Genesis(1)].State.Token;
        cluster.Trls.Inject = n => cluster.Trls.Requests[n - 1].Write.ExpectedToken == oldToken && cluster.Trls.Requests[n - 1].Write.AppendLength != 0 ? Fault.DelayEffect : Fault.None;
        foreach (var node in cluster.Nodes) await node.Write(2, 2);
        cluster.Advance(10);
        Assert.True(second.Peers.InlineBytes > 0 && third.Peers.InlineBytes > 0);
        Assert.Equal(second.Capture.Completed, second.Status.Current.Databases[0].Compared!.Value.Position);
        Assert.Equal(1ul, await cluster.RestoreEvent()); // Followers matched leader-only bytes.
        // Unpublished matches are not canonical: local retention keeps them for a recheck against the next leader.
        Assert.NotEqual(second.Capture.Completed, second.Capture.Acknowledged);
        first.Storage.Unavailable = true;
        cluster.Isolated.Add("first");
        cluster.Advance(140);
        var replacement = Assert.Single(cluster.Nodes, n => n.Coordinator.Role == ReplicationNodeRole.Leader);
        Assert.NotSame(first, replacement);
        Assert.True(JsonNode.Parse(cluster.Record.Json)!["term"]!.GetValue<ulong>() > oldTerm);
        Assert.Equal(2ul, await cluster.RestoreEvent());
        var applied = cluster.Trls.Applied;
        cluster.Trls.CompleteDelayed();
        Assert.Equal(applied, cluster.Trls.Applied); // Old-token append cannot land after adoption.
        first.Storage.Unavailable = false;
        cluster.Isolated.Clear();
        cluster.Advance(30);
        Assert.Equal(ReplicationNodeRole.Follower, first.Coordinator.Role);
        foreach (var node in cluster.Nodes) await node.Write(3, 3);
        cluster.Advance(20);
        Assert.Equal(3ul, await cluster.RestoreEvent());
        Assert.All(cluster.Nodes, n => { Assert.Equal(2, n.Applied); Assert.Equal(0, n.Restarts); Assert.False(n.Run.IsCompleted); });
    }

    [Fact]
    public async Task LaggingFollowerTakesOverAfterCatchingUpWithoutRestart()
    {
        await using var cluster = await Cluster.Create();
        var first = cluster.Start("first");
        var second = cluster.Start("second");
        cluster.Advance(10);
        Assert.Equal(ReplicationNodeRole.Leader, first.Coordinator.Role);
        await first.Write(2, 2);
        await first.Write(3, 3);
        cluster.Advance(10);
        Assert.Equal(3ul, await cluster.RestoreEvent()); // Published beyond the follower's local execution.
        first.Storage.Unavailable = true;
        cluster.Isolated.Add("first");
        cluster.Advance(140);
        Assert.Equal(ReplicationNodeRole.Activating, second.Coordinator.Role);
        Assert.NotNull(second.Leases.Current); // Keeps the lease while the host catches up.
        await second.Write(2, 2);
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Activating, second.Coordinator.Role);
        await second.Write(3, 3);
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Leader, second.Coordinator.Role);
        await second.Write(4, 4);
        cluster.Advance(20);
        Assert.Equal(4ul, await cluster.RestoreEvent());
        Assert.Equal(0, second.Restarts);
    }

    [Fact]
    public async Task LocalCompactionOfStartupTrlsDoesNotBreakFailoverOrFollowerRecheck()
    {
        await using var cluster = await Cluster.Create();
        var first = cluster.Start("first", compactionTicks: 7, smallLogs: true);
        var second = cluster.Start("second", compactionTicks: 7, smallLogs: true);
        var third = cluster.Start("third", compactionTicks: 7, smallLogs: true);
        cluster.Advance(10);
        Assert.Equal(ReplicationNodeRole.Leader, first.Coordinator.Role);
        ulong id = 2;
        for (; id < 40; id++)
        {
            // Overwritten values create waste, so compaction moves live data and deletes old TRLs.
            foreach (var node in cluster.Nodes) await node.Write(id, (byte)id, 300, (byte)(id % 3));
            cluster.Advance(3);
        }
        cluster.Advance(50);
        Assert.Null(second.Files.GetFile(1)); // The restored startup TRL is gone on the followers.
        Assert.Null(third.Files.GetFile(1));
        first.Storage.Unavailable = true;
        cluster.Isolated.Add("first");
        cluster.Advance(200);
        var leader = Assert.Single(cluster.Nodes, n => n.Coordinator.Role == ReplicationNodeRole.Leader);
        var follower = Assert.Single(cluster.Nodes, n => n != first && n != leader);
        Assert.Equal(ReplicationNodeRole.Follower, follower.Coordinator.Role);
        foreach (var node in new[] { leader, follower }) await node.Write(id, 7, 300, 1);
        cluster.Advance(30);
        Assert.Equal(id, await cluster.RestoreEvent());
        Assert.Equal(leader.Capture.Completed, follower.Status.Current.Databases[0].Compared!.Value.Position);
        Assert.All(new[] { leader, follower }, n => Assert.Equal(0, n.Restarts));
    }

    [Fact]
    public async Task MalformedLeaderRecordRequestsRestartInsteadOfCrashingTheNode()
    {
        await using var cluster = await Cluster.Create();
        // A newer generation keeps this node from contending, so it must follow a leader that has no session.
        cluster.Record = new("1", """{"format":1,"clusterId":"cluster","term":3,"applicationGeneration":2,"databaseNames":["main"]}""");
        var follower = cluster.Start("follower");
        cluster.Advance(30);
        Assert.Equal(1, follower.Restarts);
        await follower.Run.WaitAsync(TimeSpan.FromSeconds(10)); // Completes normally; a crash would rethrow here.
        Assert.Equal(ReplicationNodeRole.RestartRequired, follower.Coordinator.Role);
    }

    [Fact]
    public async Task CanonicalWritesSlowerThanRequestTimeoutStillPublish()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader");
        cluster.Advance(10);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        leader.Storage.WriteDelayTicks = 40; // RequestTimeout is 15 ticks.
        await leader.Write(2, 2);
        cluster.Advance(80);
        Assert.Equal(2ul, await cluster.RestoreEvent());
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        Assert.Equal(0, leader.Restarts);
    }

    [Fact]
    public async Task SlowCheckpointCompletesWithoutHoldingBackPublication()
    {
        await using var cluster = await Cluster.Create();
        // The upload spans several request timeouts and poll intervals.
        var leader = cluster.Start("leader", maintain: true, checkpointDelayTicks: 60);
        cluster.Advance(10);
        Assert.Equal(ReplicationNodeRole.Leader, leader.Coordinator.Role);
        Assert.Equal(1, leader.Storage.CheckpointAttempts);
        await leader.Write(2, 2);
        cluster.Advance(25);
        Assert.Equal(0, leader.Storage.CheckpointsPublished);
        Assert.Equal(2ul, await cluster.RestoreEvent()); // Published while the upload was still in flight.
        cluster.Advance(60);
        Assert.Equal(1, leader.Storage.CheckpointsPublished);
        Assert.Equal(1, leader.Storage.CheckpointAttempts); // Never cancelled and restarted from scratch.
        Assert.Equal(0, leader.Restarts);
    }

    [Fact]
    public async Task CheckpointRetriesFenceAndDelayFatalRestartDespiteHealthyRenewalsAndIdleInput()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", progressTimeoutTicks: 60, restartDelayTicks: 100, failCheckpoint: true);
        cluster.Advance(80);
        Assert.True(leader.Storage.CheckpointAttempts > 1);
        Assert.True(leader.Storage.Renews > 0);
        Assert.Null(leader.Leases.Current);
        Assert.False(leader.Status.Current.Ready);
        Assert.Equal(0, leader.FatalRestarts);
        cluster.Advance(100);
        Assert.Equal(1, leader.FatalRestarts);
        Assert.Contains("checkpoint maintenance", leader.FatalReason);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FatalRecoveryFencesImmediatelyAndDelaysRestartWhileHealthyFollowerTakesOver(bool ignoreCancellation)
    {
        await using var cluster = await Cluster.Create();
        var failed = cluster.Start("failed", progressTimeoutTicks: 60, blockActivation: true, restartDelayTicks: 200);
        failed.Storage.IgnoreWriteCancellation = ignoreCancellation;
        var healthy = cluster.Start("healthy");
        cluster.Advance(100);
        Assert.Null(failed.Leases.Current);
        Assert.False(failed.Status.Current.Ready);
        Assert.Equal(0, failed.FatalRestarts);
        Assert.False(failed.Run.IsCompleted);
        var renewals = failed.Storage.Renews;
        var acquisitions = failed.Storage.Acquires;
        // Even shutdown or a late successful response must not cancel or bypass an already chosen fatal delay.
        cluster.WithoutContext(() =>
        {
            failed.Cancellation.Cancel();
            failed.Storage.HoldWrites!.TrySetResult();
        });
        cluster.Advance(150);
        Assert.Equal(ReplicationNodeRole.Leader, healthy.Coordinator.Role);
        Assert.Equal(renewals, failed.Storage.Renews);
        Assert.Equal(acquisitions, failed.Storage.Acquires);
        Assert.Equal(0, failed.FatalRestarts);
        Assert.False(failed.Run.IsCompleted);
        cluster.Advance(20);
        Assert.Equal(1, failed.FatalRestarts);
        cluster.Advance(200);
        Assert.Equal(1, failed.FatalRestarts);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PublicationWatchdogFencesDespiteSuccessfulRenewalsAndUncooperativeStorage(bool ignoreCancellation)
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", progressTimeoutTicks: 60);
        cluster.Advance(10);
        var authority = leader.Leases.Current!;
        leader.Storage.HoldWrites = new();
        leader.Storage.IgnoreWriteCancellation = ignoreCancellation;
        await leader.Write(2, 2);
        cluster.Advance(100);
        Assert.Equal(1, leader.FatalRestarts);
        Assert.Contains("publication", leader.FatalReason);
        Assert.True(leader.Storage.Renews > 0);
        Assert.True(authority.IsFenced);
        Assert.False(leader.Status.Current.Ready);
        Assert.Equal(0, leader.Restarts);
        Assert.Equal(1ul, await cluster.RestoreEvent());
        var renewals = leader.Storage.Renews;
        cluster.Advance(200);
        Assert.Equal(renewals, leader.Storage.Renews);
        Assert.Equal(1, leader.FatalRestarts);
        cluster.WithoutContext(leader.Storage.HoldWrites.SetResult);
        leader.Storage.HoldWrites = null;
        await leader.Run;
        Assert.Equal(1ul, await cluster.RestoreEvent()); // The late write did not become canonical.
    }

    [Fact]
    public async Task RepeatedActivationRetriesDoNotResetTheProgressDeadline()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", progressTimeoutTicks: 60, blockActivation: true);
        cluster.Advance(100);
        Assert.Equal(1, leader.FatalRestarts);
        Assert.Contains("activation", leader.FatalReason);
        Assert.Null(leader.Leases.Current);
        Assert.Equal(1ul, await cluster.RestoreEvent());
        Assert.False(leader.Status.Current.Ready);
        Assert.Equal(0, leader.Applied);
    }

    [Fact]
    public async Task IdleLeaderAndUnavailableFollowerRestoreDoNotTriggerProgressRecovery()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", progressTimeoutTicks: 60);
        var follower = cluster.Start("follower", unavailable: true, progressTimeoutTicks: 60);
        cluster.Advance(500);
        Assert.True(leader.Status.Current.Ready);
        Assert.Equal(0, leader.FatalRestarts);
        Assert.Equal(0, follower.FatalRestarts);
        Assert.Equal(0, follower.Storage.Acquires);
        Assert.Equal(ReplicationNodeRole.Restoring, follower.Coordinator.Role);
    }

    [Fact]
    public async Task SuccessfulPublicationClearsDeadlineAndShutdownCannotTriggerFatalRecovery()
    {
        await using var cluster = await Cluster.Create();
        var leader = cluster.Start("leader", progressTimeoutTicks: 60);
        cluster.Advance(10);
        cluster.Trls.Inject = _ => Fault.DelayEffect;
        await leader.Write(2, 2);
        cluster.Advance(20);
        cluster.Trls.CompleteDelayed();
        cluster.Trls.Inject = null;
        cluster.Advance(200);
        Assert.Equal(2ul, await cluster.RestoreEvent());
        Assert.Equal(0, leader.FatalRestarts);
        leader.Storage.HoldWrites = new();
        leader.Storage.IgnoreWriteCancellation = true;
        await leader.Write(3, 3);
        cluster.Advance(10);
        cluster.WithoutContext(leader.Cancellation.Cancel);
        cluster.Advance(200);
        Assert.Equal(0, leader.FatalRestarts);
        cluster.WithoutContext(leader.Storage.HoldWrites.SetResult);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => leader.Run);
    }

    [Fact]
    public async Task RenewalIsIndependentOfBlockedPublicationAndLatePeerRepliesCannotAcknowledge()
    {
        await using var cluster = await Cluster.Create();
        var first = cluster.Start("first");
        var second = cluster.Start("second");
        cluster.Advance(10);
        first.Storage.HoldWrites = new();
        second.Peers.HoldReplies = new();
        await first.Write(2, 2);
        await second.Write(2, 2);
        var acknowledged = second.Capture.Acknowledged;
        var term = JsonNode.Parse(cluster.Record.Json)!["term"]!.GetValue<ulong>();
        cluster.Advance(300);
        Assert.Equal(term, JsonNode.Parse(cluster.Record.Json)!["term"]!.GetValue<ulong>());
        Assert.Equal(ReplicationNodeRole.Leader, first.Coordinator.Role);
        Assert.Equal(acknowledged, second.Capture.Acknowledged);
        Assert.Equal(1ul, await cluster.RestoreEvent());
        cluster.WithoutContext(() =>
        {
            first.Storage.HoldWrites.SetResult();
            first.Storage.HoldWrites = null;
            second.Peers.HoldReplies.SetResult();
            second.Peers.HoldReplies = null;
        });
        cluster.Advance(30);
        Assert.Equal(2ul, await cluster.RestoreEvent());
        Assert.Equal(second.Capture.Completed, second.Capture.Acknowledged);
        Assert.Equal(0, second.Restarts);
    }

    [Fact]
    public async Task PeerAuthenticationRejectsWrongKeyAndOldSessionIdentity()
    {
        await using var cluster = await Cluster.Create();
        var first = cluster.Start("first");
        cluster.Advance(10);
        var json = JsonNode.Parse(cluster.Record.Json)!;
        var identity = new ReplicationPeerIdentity("cluster", json["term"]!.GetValue<ulong>(),
            json["sessionId"]!.GetValue<string>(), "first", json["apiKey"]!.GetValue<string>());
        await Assert.ThrowsAsync<IOException>(() => cluster.Transport.ConnectAsync(identity with { ApiKey = "wrong" }, default).AsTask());
        await Assert.ThrowsAsync<IOException>(() => cluster.Transport.ConnectAsync(identity with { SessionId = "previous" }, default).AsTask());
        using var accepted = await cluster.Transport.ConnectAsync(identity, default);
        Assert.True((await accepted.PollAsync([new("main")], 1, TimeSpan.FromTicks(10), 0, default)).Granted);
        Assert.DoesNotContain(identity.ApiKey, identity.ToString());
    }

    [Fact]
    public async Task StartupOutagePreventsElectionAndDivergenceRequestsRestartWithoutStoppingLocalWork()
    {
        await using var cluster = await Cluster.Create();
        var first = cluster.Start("first");
        var second = cluster.Start("second", true);
        cluster.Advance(20);
        Assert.Equal(ReplicationNodeRole.Restoring, second.Coordinator.Role);
        Assert.Equal(0, second.Storage.Acquires);
        Assert.False(second.Status.Current.Ready);
        second.Storage.Unavailable = false;
        cluster.Advance(10);
        await first.Write(2, 2);
        await second.Write(2, 9);
        cluster.Advance(20);
        Assert.Equal(1, second.Restarts);
        Assert.Equal(ReplicationNodeRole.RestartRequired, second.Coordinator.Role);
        Assert.False(second.Status.Current.Ready);
        await second.Run;
        await second.Write(3, 3);
        Assert.Equal(2, second.Applied);
        Assert.Equal(2ul, await cluster.RestoreEvent());
    }
}
