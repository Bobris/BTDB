using System;
using BTDB.KVDBLayer;
using BTDB.LSM.Format;
using BTDB.LSM.Storage;
using BTDBTest;
using Xunit.Abstractions;

namespace BTDB.LSM.Test.Api;

static class TestLease
{
    /// For tests that are not about the lease. A busy machine can leave the process without a free pool thread for
    /// longer than the default lease, which then rightly ends the writer in the middle of a test.
    internal static readonly TimeSpan Unbroken = TimeSpan.FromHours(1);
}

/// The shared IKeyValueDB contract suite with default options: everything stays in the memtable for small tests.
public class LsmKeyValueDBTest(ITestOutputHelper testOutputHelper) : KeyValueDBTestBase(testOutputHelper)
{
    protected override IKeyValueDB NewKeyValueDB() =>
        LsmKeyValueDB.OpenAsync(new()
        {
            Storage = new InMemoryLsmStorage(), AcquireWriterLeaseOnOpen = true, LeaseDuration = TestLease.Unbroken
        }).AsTask().GetAwaiter().GetResult();
}

/// The shared suite with a tiny memtable and tiny blocks, so tests constantly flush, merge tables, use multi-block
/// tables, range tombstones and rank or select across several components.
public class LsmKeyValueDBTinyTest(ITestOutputHelper testOutputHelper) : KeyValueDBTestBase(testOutputHelper)
{
    protected override IKeyValueDB NewKeyValueDB() => LsmKeyValueDB.OpenAsync(new()
    {
        Storage = new InMemoryLsmStorage(), AcquireWriterLeaseOnOpen = true,
        LeaseDuration = TestLease.Unbroken, MemtableSize = 2048, BlockSize = 256, RestartInterval = 4, IndexPartitionSize = 64,
        PointDeleteRangeLimit = 2, Level0CompactionTrigger = 2, LevelBaseBytes = 8192, LevelMultiplier = 4,
        LevelCount = 5, TargetFileSize = 4096, BlockCache = new LsmBlockCache(64 * 1024)
    }).AsTask().GetAwaiter().GetResult();
}

/// The shared suite with tiny settings and every non-empty value stored in value files, so reads, compaction copies
/// handles and value-file garbage collection are exercised by every test.
public class LsmKeyValueDBSeparatedValuesTest(ITestOutputHelper testOutputHelper) : KeyValueDBTestBase(testOutputHelper)
{
    protected override IKeyValueDB NewKeyValueDB() => LsmKeyValueDB.OpenAsync(new()
    {
        Storage = new InMemoryLsmStorage(), AcquireWriterLeaseOnOpen = true,
        LeaseDuration = TestLease.Unbroken, MemtableSize = 2048, BlockSize = 256, RestartInterval = 4, IndexPartitionSize = 64,
        PointDeleteRangeLimit = 2, Level0CompactionTrigger = 2, LevelBaseBytes = 8192, LevelMultiplier = 4,
        LevelCount = 5, TargetFileSize = 4096, ValueSeparationThreshold = 0, ValueGcThreshold = 0.6,
        BlockCache = new LsmBlockCache(64 * 1024)
    }).AsTask().GetAwaiter().GetResult();
}

/// The shared suite with tiny settings and synchronous flush and compaction in the committing writer.
public class LsmKeyValueDBSynchronousTest(ITestOutputHelper testOutputHelper) : KeyValueDBTestBase(testOutputHelper)
{
    protected override IKeyValueDB NewKeyValueDB() => LsmKeyValueDB.OpenAsync(new()
    {
        Storage = new InMemoryLsmStorage(), AcquireWriterLeaseOnOpen = true,
        LeaseDuration = TestLease.Unbroken, MemtableSize = 2048, BlockSize = 256, RestartInterval = 4,
        IndexPartitionSize = 64, PointDeleteRangeLimit = 2, Level0CompactionTrigger = 2, LevelBaseBytes = 8192,
        LevelMultiplier = 4, LevelCount = 5, TargetFileSize = 4096, BackgroundCompaction = false,
        BlockCache = new LsmBlockCache(64 * 1024)
    }).AsTask().GetAwaiter().GetResult();
}
