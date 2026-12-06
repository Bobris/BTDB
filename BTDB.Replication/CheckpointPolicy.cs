using System;
using BTDB.KVDBLayer;

namespace BTDB.Replication;

/// <summary>
/// When the leader publishes a checkpoint (a whole KVI, plus the PVLs it needs) and collects what older checkpoints no
/// longer need. A checkpoint is worth the transaction log appended since the previous one, which a restore would replay
/// and which cleanup can then delete, and costs an upload of the whole key index. So one is due, at most once per
/// <see cref="MinimumInterval"/>, when the published log grew by <see cref="MinimumTransactionLogBytes"/> and by
/// <see cref="KeyIndexRatio"/> times the previous KVI's length, when the log rotated to a new TRL, or when
/// <see cref="MaximumInterval"/> passed. A due run of an unchanged database exports nothing but still collects, so
/// deletions due by then happen. The first run of every leader session publishes, because cleanup needs a checkpoint
/// confirmed by the current session.
/// </summary>
public sealed record CheckpointPolicy
{
    /// <summary>Fewest time between runs, whatever was appended; positive.</summary>
    public TimeSpan MinimumInterval { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>Most time between runs, which bounds how much a quiet database replays and how late cleanup runs; at
    /// least <see cref="MinimumInterval"/>.</summary>
    public TimeSpan MaximumInterval { get; init; } = TimeSpan.FromDays(1);

    /// <summary>Fewest appended bytes that make a checkpoint due before <see cref="MaximumInterval"/>.</summary>
    public ulong MinimumTransactionLogBytes { get; init; } = 64UL * 1024 * 1024;

    /// <summary>Appended bytes, as a multiple of the previous KVI's length, that make a checkpoint due; zero ignores
    /// the KVI's length. With 1, replaying the log after a checkpoint never costs much more than one export.</summary>
    public double KeyIndexRatio { get; init; } = 1;

    /// <summary>Every <paramref name="interval"/> while anything changed, regardless of how much: the behavior of the
    /// constructors that take a <see cref="TimeSpan"/>.</summary>
    public static CheckpointPolicy Every(TimeSpan interval) => new() { MinimumInterval = interval, MaximumInterval = interval };

    internal void Validate()
    {
        if (MinimumInterval <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(MinimumInterval), "The minimum interval must be positive.");
        if (MaximumInterval < MinimumInterval)
            throw new ArgumentOutOfRangeException(nameof(MaximumInterval), "The maximum interval must be at least the minimum.");
        if (!(KeyIndexRatio >= 0) || double.IsInfinity(KeyIndexRatio))
            throw new ArgumentOutOfRangeException(nameof(KeyIndexRatio), "The ratio must be a finite non-negative number.");
    }

    /// <summary>Whether a run that may start now (at least <see cref="MinimumInterval"/> after the previous one) is
    /// due: <paramref name="published"/> is the canonical log's end, <paramref name="cut"/> the published checkpoint's.</summary>
    internal bool IsDue(TimeSpan sinceLastRun, TransactionLogPosition cut, TransactionLogPosition published, ulong? keyIndexLength)
    {
        if (sinceLastRun >= MaximumInterval) return true;
        if (published.FileId != cut.FileId) return published.FileId > cut.FileId;
        if (published.Offset <= cut.Offset) return false;
        var appended = (ulong)(published.Offset - cut.Offset);
        var threshold = Math.Max((double)MinimumTransactionLogBytes, KeyIndexRatio * (keyIndexLength ?? 0));
        return appended >= threshold;
    }
}
