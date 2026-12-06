namespace BTDB.KVDBLayer;

/// <summary>
/// The TRL limits of a replicated database that sets no <see cref="KeyValueDBOptions.TransactionLogSizeStrategy"/>.
/// A young database rotates small logs, which keeps restores and checkpoint cleanup cheap, and a large one rotates
/// fewer, bigger logs: the first 50 TRLs rotate at 256 MiB, the next 50 at 512 MiB, the next 100 at 1 GiB and every
/// later one at 2 GiB. Replication allocates odd TRL IDs that grow by two, so the n-th TRL has ID 2n - 1. Every TRL
/// may grow to 4095 MiB within one transaction before the transaction is split between commands.
/// </summary>
public sealed class ReplicationTransactionLogSizeStrategy : ITransactionLogSizeStrategy
{
    public static readonly ReplicationTransactionLogSizeStrategy Instance = new();

    const uint MiB = 1024 * 1024;

    /// <summary>The hard limit of every TRL: native offsets are 32-bit.</summary>
    public const uint HardLimit = 4095 * MiB;

    public TransactionLogSizeLimits GetLimits(uint transactionLogFileId)
    {
        var ordinal = transactionLogFileId / 2 + 1; // IDs 1, 3, 5, ... are the 1st, 2nd, 3rd, ... TRL
        var softLimit = ordinal switch
        {
            <= 50 => 256 * MiB,
            <= 100 => 512 * MiB,
            <= 200 => 1024 * MiB,
            _ => 2048 * MiB
        };
        return new(softLimit, HardLimit);
    }
}
