using BTDB.Allocators;

namespace BTDB.KVDBLayer;

public class KeyValueDBOptions
{
    public IFileCollection? FileCollection;
    public ICompressionStrategy? Compression = new SnappyCompressionStrategy();
    public IKviCompressionStrategy KviCompressionStrategy = new DefaultCompressionKviStrategy();
    public const uint DefaultFileSplitSize = int.MaxValue;

    /// Size target for PVLs and chunk storage, and for TRLs when no strategy is supplied: of a replicated database only
    /// when set to something else than DefaultFileSplitSize.
    public uint FileSplitSize = DefaultFileSplitSize;
    /// Automatically size local files; a TransactionLogSizeStrategy still exclusively controls TRL limits.
    public bool AutoAdjustFileSize = false;

    /// Optional deterministic per-TRL soft and hard limits. Does not control PVL sizing.
    /// The strategy and its ID-to-size mapping must remain unchanged for the database's lifetime.
    /// A replicated database without one, and with the default FileSplitSize, uses ReplicationTransactionLogSizeStrategy.Instance.
    public ITransactionLogSizeStrategy? TransactionLogSizeStrategy;
    /// Optional tracking of complete and acknowledged TRL positions for replication and compaction retention.
    /// Requires IFileReplicatedCollection and BTreeKeyValueDB.OpenAsync.
    public TransactionLogCapture? TransactionLogCapture;

    public ICompactorScheduler? CompactorScheduler = KVDBLayer.CompactorScheduler.Instance;
    public IKeyValueDBLogger? Logger;
    /// Historical opening is supported only with standalone file collections.
    public ulong? OpenUpToCommitUlong;
    /// History retention is supported only with standalone file collections.
    public ulong? PreserveHistoryUpToCommitUlong;
    public ulong? CompactorReadBytesPerSecondLimit;
    public ulong? CompactorWriteBytesPerSecondLimit;
    public IOffHeapAllocator? Allocator;
    public bool ReadOnly;

    /// Require explicit read-only or asynchronous writing transactions instead of StartTransaction.
    public bool RequireExplicitTransactions;

    /// If true it will try to recover data in DB as much as possible. If false, opening a database whose oldest
    /// transaction logs are missing and that has no usable key index fails, and leaves the files for a lenient open.
    public bool LenientOpen;
}
