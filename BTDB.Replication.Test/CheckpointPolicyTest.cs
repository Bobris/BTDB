using System;
using BTDB.KVDBLayer;
using Xunit;

namespace BTDB.Replication.Test;

public class CheckpointPolicyTest
{
    static readonly CheckpointPolicy Policy = new()
    {
        MinimumInterval = TimeSpan.FromMinutes(5), MaximumInterval = TimeSpan.FromHours(24),
        MinimumTransactionLogBytes = 1000, KeyIndexRatio = 2
    };

    static readonly TransactionLogPosition Cut = new(3, 500);

    [Theory]
    [InlineData(3u, 500u, null, false)] // nothing appended
    [InlineData(3u, 1499u, null, false)] // below the minimum
    [InlineData(3u, 1500u, null, true)] // the minimum, the KVI's length unknown
    [InlineData(3u, 1500u, 499ul, true)] // twice the KVI is below the minimum
    [InlineData(3u, 1500u, 501ul, false)] // twice the KVI is above it
    [InlineData(3u, 1502u, 501ul, true)]
    [InlineData(5u, 10u, 1_000_000ul, true)] // the log rotated
    [InlineData(1u, 10u, null, false)] // an older position never counts
    public void AppendedLogOrRotationMakesACheckpointDue(uint fileId, uint offset, ulong? keyIndexLength, bool due) =>
        Assert.Equal(due, Policy.IsDue(TimeSpan.FromMinutes(5), Cut, new(fileId, offset), keyIndexLength));

    [Fact]
    public void TheMaximumIntervalMakesACheckpointDueWhateverWasAppended()
    {
        Assert.False(Policy.IsDue(TimeSpan.FromHours(24) - TimeSpan.FromTicks(1), Cut, Cut, null));
        Assert.True(Policy.IsDue(TimeSpan.FromHours(24), Cut, Cut, null));
    }

    [Fact]
    public void EveryIsDueAfterItsIntervalAlone()
    {
        var every = CheckpointPolicy.Every(TimeSpan.FromMinutes(5));
        Assert.True(every.IsDue(TimeSpan.FromMinutes(5), Cut, Cut, null));
        every.Validate();
    }

    [Fact]
    public void InconsistentSettingsAreRejected()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new CheckpointPolicy { MinimumInterval = TimeSpan.Zero }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            new CheckpointPolicy { MinimumInterval = TimeSpan.FromHours(2), MaximumInterval = TimeSpan.FromHours(1) }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new CheckpointPolicy { KeyIndexRatio = -1 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new CheckpointPolicy { KeyIndexRatio = double.NaN }.Validate());
        new CheckpointPolicy().Validate();
    }

    [Theory]
    [InlineData(1u, 256u)]
    [InlineData(99u, 256u)] // the 50th TRL
    [InlineData(101u, 512u)]
    [InlineData(199u, 512u)] // the 100th
    [InlineData(201u, 1024u)]
    [InlineData(399u, 1024u)] // the 200th
    [InlineData(401u, 2048u)]
    [InlineData(uint.MaxValue, 2048u)]
    public void ReplicatedTrlsGrowWithTheirOrdinal(uint fileId, uint softMiB)
    {
        var limits = ReplicationTransactionLogSizeStrategy.Instance.GetLimits(fileId);
        Assert.Equal(softMiB * 1024 * 1024, limits.SoftLimit);
        Assert.Equal(4095u * 1024 * 1024, limits.HardLimit);
    }

    [Theory]
    [InlineData(false, false, 256L * 1024 * 1024)]
    [InlineData(true, false, 8096L)]
    [InlineData(false, true, 4096L)]
    public async System.Threading.Tasks.Task AReplicatedDatabaseWithoutOwnSizingUsesTheTiers(bool ownSplitSize, bool ownStrategy, long expected)
    {
        using var local = new InMemoryReplicationFileStorage();
        var options = new KeyValueDBOptions
        {
            FileCollection = new LocalReplicatedCollection(local), TransactionLogCapture = new TransactionLogCapture(),
            Compression = new NoCompressionStrategy(), CompactorScheduler = null
        };
        if (ownSplitSize) options.FileSplitSize = 8096;
        if (ownStrategy) options.TransactionLogSizeStrategy = new FixedStrategy();
        using var db = await BTreeKeyValueDB.OpenAsync(options);
        using (var tr = await db.StartWritingTransaction(1))
        {
            using var cursor = tr.CreateCursor();
            cursor.CreateOrUpdateKeyValue([1], [1]);
            tr.Commit();
        }
        Assert.Equal(expected, db.MaxTrLogFileSize);
    }

    sealed class FixedStrategy : ITransactionLogSizeStrategy
    {
        public TransactionLogSizeLimits GetLimits(uint transactionLogFileId) => new(4096, 8192);
    }
}
